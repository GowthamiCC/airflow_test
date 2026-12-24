"""
CALENDAR CACHE - LAYER 3: CALENDAR DB TEST   (plugin code NOT changed, DB connection NOT changed)

DAG name to search:  calendar_cache_db_test
  * one task per scenario (own box in the Grid, own log); "summary" at the end
  * scheduler not starting runs?  airflow dags test calendar_cache_db_test   (from any Airflow pod)

Layer 3 = the calendar database: CALENDAR.GET_RUN_DATES(run_calendar, exclude_calendar)
The plugin only goes there when RAM AND the Airflow Variable have no usable dates.
Each task runs in a new pod, so RAM is always empty; YOU remove the Variable layer by deleting the Variables.

HOW TO RUN
  1. Fill CALENDARS (real calendars with future dates) and, optionally, EMPTY_CALENDAR below.
  2. Deploy. Open task "db_preconditions" -> Logs: it lists the exact Variable keys to delete.
  3. Admin -> Variables: delete those cached_dates_for_... keys.
  4. Click Trigger. Check "summary".
  A calendar whose Variable still exists is reported as NOT TESTED (the plugin used the Variable, not the DB).

  task                        what it checks                                          expected
  db_preconditions            which cached_dates_for_... Variables still exist        all deleted (lists the keys)
  db_fetch_when_missing       per calendar: RAM empty + Variable deleted -> call      path DB (GET_RUN_DATES), next run
                              then call again in the same pod                         returned; 2nd call from RAM
  db_result_saved             the Variable the plugin wrote after the DB fetch        version 2, fetched_at = this run,
                                                                                      sorted unique YYYY-MM-DD dates
  db_read_by_other_pod        a NEW pod asks for the same calendars                   path VARIABLE, no DB call - the
                                                                                      fetch is shared with every pod
  db_exclude_applied          run-only vs run + exclude of the same run calendar      run + exclude dates are the run
                              (needs both in CALENDARS)                               dates minus the excluded days
  db_empty_calendar           EMPTY_CALENDAR (real calendar with 0 dates in the DB)   DB -> 0 rows -> "No active data"
                              called twice                                            error, nothing cached, back-off;
                                                                                      2nd call: back-off, no DB call

Nothing is written by this DAG itself. The only writes are the plugin's own: after a DB fetch it saves the
correct dates into the Variable, exactly as it does for any DAG.
"""
from datetime import date, datetime, timezone
import json
import logging
import threading
import time

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

# ---- your calendar plugin: plugins/custom_calendar_timetable.py (not changed) ----
import custom_calendar_timetable as calendar_plugin
from custom_calendar_timetable import CustomCalendarTimetable

# ====================== FILL IN HERE ======================
# Real calendars with future dates. One entry per line:
#   "run_calendar"                          -> run calendar only
#   ("run_calendar", "exclude_calendar")    -> run calendar + exclude calendar
# Tip: include the same run calendar alone AND with an exclude calendar, for db_exclude_applied.
CALENDARS = [
    # "prf_nyse_business_next_day",
    # ("prf_nyse_business_next_day", "nyse_holidays"),
]
EMPTY_CALENDAR = ""    # optional: a real calendar with NO dates in the DB, e.g. "mdd_2nd_bday_mth_cal"
# ==========================================================

DAG_ID = "calendar_cache_db_test"
START_DATE = datetime(2026, 12, 1, tzinfo=timezone.utc)
log = logging.getLogger("airflow.task")
BAR = "█" * 100
TASKS = ["db_preconditions", "db_fetch_when_missing", "db_result_saved", "db_read_by_other_pod",
         "db_exclude_applied", "db_empty_calendar"]
MARKS = (("Skipping GET_RUN_DATES", "BACKOFF"), ("Ignoring invalid metadata cache", "INVALID"),
         ("Cache refreshed from variable", "VARIABLE"), ("already in progress", "LOCK-BUSY"),
         ("Invoking GET_RUN_DATES", "DB"), ("returned no data", "0-ROWS"),
         ("Unable to refresh calendar", "DB-ERROR"))


# ------------------------------------------------------------------ helpers
def _entries():
    out = []
    for item in CALENDARS:
        if isinstance(item, (tuple, list)):
            r, e = (list(item) + [None, None])[:2]
        else:
            r, e = item, None
        r = str(r).strip() if r else ""
        e = str(e).strip() if e else None
        if not r:
            raise ValueError(f"CALENDARS: every entry needs a run calendar, got {item!r}")
        if (r, e) not in out:
            out.append((r, e))
    if not out:
        raise ValueError("CALENDARS is empty - add at least one real calendar at the top of the file")
    return out


def _sdk_variable():
    from airflow.sdk import Variable as SdkVariable
    return SdkVariable


def _use_task_safe_airflow_access(module):
    """Inside a task Airflow 3 blocks airflow.models.Variable.set ("Session must be set before!").
    For THIS test process only, point the plugin module at the task-safe airflow.sdk versions, so the plugin
    can save the fetched dates into the Variable from inside a task, as it does in the scheduler."""
    SdkVariable = _sdk_variable()
    missing = object()

    class TaskSafeVariable:
        @staticmethod
        def get(key, default_var=missing, deserialize_json=False, **kw):
            if default_var is missing and "default" in kw:
                default_var = kw["default"]
            if default_var is missing:
                return SdkVariable.get(key, deserialize_json=deserialize_json)
            return SdkVariable.get(key, default=default_var, deserialize_json=deserialize_json)

        @staticmethod
        def set(key, value, description=None, serialize_json=False, **kw):
            return SdkVariable.set(key, value, description=description, serialize_json=serialize_json)

        @staticmethod
        def delete(key, **kw):
            if hasattr(SdkVariable, "delete"):
                return SdkVariable.delete(key)
            return None

    if hasattr(module, "Variable"):
        module.Variable = TaskSafeVariable
    try:
        from airflow.sdk import Connection as SdkConnection
        if hasattr(module, "Connection"):
            module.Connection = SdkConnection
    except ImportError:
        pass


def _plugin(run, excl):
    _use_task_safe_airflow_access(calendar_plugin)
    tt = CustomCalendarTimetable(run_calendar=run, exclude_calendar=excl)
    _reset(tt._metadata_key())          # empty RAM in this pod (a new pod is already empty)
    return tt


def _reset(key):
    with calendar_plugin._PROCESS_CACHE_LOCK:
        calendar_plugin._PROCESS_CACHE.pop(key, None)
    with calendar_plugin._EMPTY_RESULT_BACKOFF_LOCK:
        calendar_plugin._EMPTY_RESULT_BACKOFF.pop(key, None)


def _var(key):
    try:
        raw = _sdk_variable().get(key, default=None)
    except Exception:
        raw = None
    st = {"exists": raw is not None, "fetched_at": None, "dates": None, "version": None}
    if raw is None:
        st["text"] = "MISSING"
        return st
    try:
        rec = json.loads(raw)
        st.update(version=rec.get("version"), fetched_at=rec.get("fetched_at"), dates=rec.get("dates"))
        st["text"] = (f"present  {len(st['dates']) if isinstance(st['dates'], list) else '?'} dates  "
                      f"fetched at {datetime.fromtimestamp(float(st['fetched_at']), timezone.utc):%Y-%m-%d %H:%M:%S} UTC")
    except Exception:
        st["text"] = "present but not valid cache JSON"
    return st


class _Capture(logging.Handler):
    def __init__(self):
        super().__init__(logging.INFO)
        self.lines, self.thread = [], threading.get_ident()

    def emit(self, record):
        if record.thread == self.thread:
            self.lines.append(record.getMessage())


def _call(tt):
    """Ask the plugin for the next run, exactly as the scheduler does."""
    from airflow.timetables.base import TimeRestriction
    plugin_log = getattr(calendar_plugin, "log", logging.getLogger(calendar_plugin.__name__))
    if plugin_log.getEffectiveLevel() > logging.INFO:
        plugin_log.setLevel(logging.INFO)
    cap = _Capture()
    plugin_log.addHandler(cap)
    nxt, err = None, None
    t0 = time.perf_counter()
    try:
        info = tt.next_dagrun_info(
            last_automated_data_interval=None,
            restriction=TimeRestriction(earliest=datetime.now(timezone.utc), latest=None, catchup=False))
        nxt = info.run_after if info is not None else None
    except Exception as exc:
        err = f"{type(exc).__name__}: {exc}"
    finally:
        ms = (time.perf_counter() - t0) * 1000
        plugin_log.removeHandler(cap)
    text = "\n".join(cap.lines)
    path = [n for m, n in MARKS if m in text] or (["RAM"] if err is None else ["?"])
    return {"ms": round(ms, 1), "next": nxt, "err": err, "path": path, "lines": cap.lines}


def _label(run, excl):
    return f"{run}" + (f" + {excl}" if excl else "")


def _block(status, scenario, expected, rows, detail=""):
    out = log.error if status == "FAIL" else log.warning
    out(BAR)
    out(f"██  LAYER 3 DB   {scenario:<24} {status}")
    out(f"██  expected : {expected}")
    for r in rows:
        out(f"██  {r}")
    if detail:
        out(f"██  detail   : {detail}")
    out(BAR)


def _push(context, scenario, status, path="", ms=None, nxt="-", detail=""):
    context["ti"].xcom_push(key="result", value={"scenario": scenario, "status": status, "path": path,
                                                 "ms": ms, "next": str(nxt), "detail": detail})
    if status == "FAIL":
        raise RuntimeError(f"{scenario}: {detail}")


# ------------------------------------------------------------------ scenarios
def db_preconditions(**context):
    entries = _entries()
    rows, present = [], []
    for run, excl in entries:
        key = CustomCalendarTimetable(run_calendar=run, exclude_calendar=excl)._metadata_key()
        st = _var(key)
        rows.append(f"{_label(run, excl):<55} {key:<70} {'still EXISTS - delete it' if st['exists'] else 'deleted'}")
        if st["exists"]:
            present.append(key)
    if EMPTY_CALENDAR.strip():
        key = CustomCalendarTimetable(run_calendar=EMPTY_CALENDAR.strip())._metadata_key()
        rows.append(f"{EMPTY_CALENDAR.strip() + ' (EMPTY_CALENDAR)':<55} {key:<70} "
                    f"{'exists (fine: the plugin deletes it)' if _var(key)['exists'] else 'deleted'}")
    status = "PASS" if not present else "CHECK"
    _block(status, "db_preconditions",
           "every cached_dates_for_... Variable below is deleted, so the plugin must go to the DB",
           [f"{'CALENDAR':<55} {'VARIABLE KEY':<70} STATE"] + rows,
           ("all deleted - the DB layer will be tested" if not present else
            f"{len(present)} Variable(s) still exist: delete them in Admin -> Variables and Trigger again "
            f"(those calendars are reported NOT TESTED)"))
    context["ti"].xcom_push(key="started_at", value=time.time())
    _push(context, "db_preconditions", status, detail=f"{len(present)} Variable(s) still present")


def db_fetch_when_missing(**context):
    entries = _entries()
    rows, results, fails, untested = [], {}, 0, 0
    for run, excl in entries:
        tt = _plugin(run, excl)
        key = tt._metadata_key()
        before = _var(key)
        r1 = _call(tt)                 # RAM empty + Variable deleted -> DB
        after = _var(key)
        r2 = _call(tt)                 # same pod again -> RAM
        if before["exists"]:
            verdict = "NOT TESTED (Variable existed)"
            untested += 1
        elif r1["path"] == ["DB"] and r1["next"] and after["exists"] and r2["path"] == ["RAM"]:
            verdict = "PASS"
        else:
            verdict = "FAIL"
            fails += 1
        results[_label(run, excl)] = {"key": key, "verdict": verdict, "db_ms": r1["ms"], "next": str(r1["next"])}
        rows += [f"{_label(run, excl)}    -> {verdict}",
                 f"    Variable before : {before['text']}",
                 f"    call 1          : path {' -> '.join(r1['path'])}   {r1['ms']:.1f} ms   "
                 f"next run: {r1['next'] or r1['err'] or 'NONE'}",
                 f"    Variable after  : {after['text']}",
                 f"    call 2 (same pod): path {' -> '.join(r2['path'])}   {r2['ms']:.1f} ms"]
        log.info(f"[DB-TEST] {_label(run, excl)} plugin log lines (call 1):\n  " + "\n  ".join(r1["lines"] or ["(none)"]))
    context["ti"].xcom_push(key="fetched", value=results)
    tested = len(entries) - untested
    status = "FAIL" if fails else ("PASS" if tested else "NOT TESTED")
    db_times = [v["db_ms"] for v in results.values() if v["verdict"] == "PASS"]
    _block(status, "db_fetch_when_missing",
           "RAM empty + Variable deleted -> plugin calls GET_RUN_DATES, returns a next run and saves the dates; "
           "the 2nd call in the same pod is answered from RAM", rows,
           f"{tested} calendar(s) tested, {untested} not tested; DB fetch time "
           + (f"avg {sum(db_times) / len(db_times):.1f} ms, max {max(db_times):.1f} ms" if db_times else "-"))
    _push(context, "db_fetch_when_missing", status, path="DB -> RAM",
          ms=max(db_times) if db_times else None,
          nxt=next(iter(results.values()))["next"] if results else "-",
          detail=f"{tested} tested, {fails} failed, {untested} not tested")


def db_result_saved(**context):
    fetched = context["ti"].xcom_pull(task_ids="db_fetch_when_missing", key="fetched") or {}
    started = context["ti"].xcom_pull(task_ids="db_preconditions", key="started_at") or 0
    rows, bad, checked = [], 0, 0
    for label, info in fetched.items():
        if info["verdict"] != "PASS":
            continue
        checked += 1
        st = _var(info["key"])
        dates = st["dates"] if isinstance(st["dates"], list) else []
        checks = {
            "version": st["version"] == calendar_plugin._CACHE_FORMAT_VERSION,
            "fetched in this run": st["fetched_at"] is not None and float(st["fetched_at"]) >= started - 5,
            "YYYY-MM-DD": all(isinstance(d, str) and len(d) == 10 for d in dates),
            "sorted": dates == sorted(dates),
            "unique": len(dates) == len(set(dates)),
            "not empty": len(dates) > 0,
        }
        ok = all(checks.values())
        bad += not ok
        rows.append(f"{label:<55} {len(dates):>5} dates  {dates[0] if dates else '-'} .. {dates[-1] if dates else '-'}  "
                    + ("ok" if ok else "PROBLEM: " + ", ".join(k for k, v in checks.items() if not v)))
    status = "NOT TESTED" if not checked else ("PASS" if not bad else "FAIL")
    _block(status, "db_result_saved",
           "after the DB fetch the plugin saved a well-formed Variable: current version, fetched in this run, "
           "sorted unique YYYY-MM-DD dates", rows or ["(no calendar was fetched from the DB)"],
           f"{checked} Variable(s) checked, {bad} with problems")
    _push(context, "db_result_saved", status, detail=f"{checked} checked, {bad} with problems")


def db_read_by_other_pod(**context):
    fetched = context["ti"].xcom_pull(task_ids="db_fetch_when_missing", key="fetched") or {}
    entries = _entries()
    rows, bad, checked, times = [], 0, 0, []
    for run, excl in entries:
        info = fetched.get(_label(run, excl))
        if not info or info["verdict"] != "PASS":
            continue
        checked += 1
        tt = _plugin(run, excl)                   # new pod: RAM empty
        r = _call(tt)
        ok = r["path"] == ["VARIABLE"] and str(r["next"]) == info["next"]
        bad += not ok
        times.append(r["ms"])
        rows.append(f"{_label(run, excl):<55} path {' -> '.join(r['path']):<10} {r['ms']:>7.1f} ms   "
                    f"next run {r['next']}   {'ok' if ok else 'PROBLEM'}")
    status = "NOT TESTED" if not checked else ("PASS" if not bad else "FAIL")
    _block(status, "db_read_by_other_pod",
           "a new pod reads the Variable the DB fetch saved - no second DB call; same next run",
           rows or ["(no calendar was fetched from the DB)"],
           f"{checked} calendar(s), Variable read avg {sum(times) / len(times):.1f} ms" if times else "")
    _push(context, "db_read_by_other_pod", status, path="VARIABLE", ms=max(times) if times else None,
          detail=f"{checked} checked, {bad} with problems")


def db_exclude_applied(**context):
    entries = _entries()
    pairs = [(r, e) for r, e in entries if e and (r, None) in entries]
    if not pairs:
        msg = "needs the same run calendar both alone and with an exclude calendar in CALENDARS"
        _block("SKIPPED", "db_exclude_applied", "-", [msg])
        return _push(context, "db_exclude_applied", "SKIPPED", detail=msg)
    rows, bad = [], 0
    for run, excl in pairs:
        run_dates = set((_var(CustomCalendarTimetable(run_calendar=run)._metadata_key())["dates"]) or [])
        pair_dates = set((_var(CustomCalendarTimetable(run_calendar=run, exclude_calendar=excl)._metadata_key())["dates"]) or [])
        removed = sorted(run_dates - pair_dates)
        extra = sorted(pair_dates - run_dates)
        ok = bool(run_dates) and bool(pair_dates) and not extra
        bad += not ok
        rows += [f"{run} + {excl}",
                 f"    run only: {len(run_dates)} dates   run + exclude: {len(pair_dates)} dates   "
                 f"removed by {excl}: {len(removed)}",
                 f"    removed dates: {', '.join(removed[:12]) or 'none in this window'}{' ...' if len(removed) > 12 else ''}"]
        if extra:
            rows.append(f"    PROBLEM: dates in run + exclude that are not in run only: {', '.join(extra[:12])}")
    status = "PASS" if not bad else "FAIL"
    _block(status, "db_exclude_applied",
           "run + exclude dates = run-only dates minus the excluded days (no extra dates)", rows,
           "the excluding is done by GET_RUN_DATES in the DB; the plugin only passes both names")
    _push(context, "db_exclude_applied", status, detail=f"{len(pairs)} pair(s), {bad} with problems")


def db_empty_calendar(**context):
    if not EMPTY_CALENDAR.strip():
        msg = "EMPTY_CALENDAR not set"
        _block("SKIPPED", "db_empty_calendar", "-", [msg])
        return _push(context, "db_empty_calendar", "SKIPPED", detail=msg)
    tt = _plugin(EMPTY_CALENDAR.strip(), None)
    key = tt._metadata_key()
    r1 = _call(tt)
    after = _var(key)
    with calendar_plugin._EMPTY_RESULT_BACKOFF_LOCK:
        backoff = key in calendar_plugin._EMPTY_RESULT_BACKOFF
    r2 = _call(tt)
    if "0-ROWS" not in r1["path"]:
        status, det = "FAIL", f"{EMPTY_CALENDAR} returned dates - choose a calendar with no dates in the DB"
    else:
        ok = r1["err"] is not None and not after["exists"] and backoff and "BACKOFF" in r2["path"] and "DB" not in r2["path"]
        status = "PASS" if ok else "FAIL"
        det = (f"error raised: {'yes' if r1['err'] else 'no'}; Variable saved: {'yes' if after['exists'] else 'no'}; "
               f"back-off set: {'yes' if backoff else 'no'}. Note: in the SCHEDULER this error is not caught and "
               f"crashes it (see the incident note)")
    _block(status, "db_empty_calendar",
           "DB returns 0 rows -> 'No active data' error, nothing cached, 60-min back-off; the 2nd call is stopped "
           "by the back-off without a DB call",
           [f"call 1: path {' -> '.join(r1['path'])}   {r1['ms']:.1f} ms   {r1['err'] or r1['next']}",
            f"Variable after call 1: {after['text']}",
            f"call 2: path {' -> '.join(r2['path'])}   {r2['ms']:.1f} ms   {r2['err'] or r2['next'] or 'NONE'}"], det)
    _push(context, "db_empty_calendar", status, path=" -> ".join(r1["path"]), ms=r1["ms"],
          nxt=r1["err"] or r1["next"], detail=det)


def summary(**context):
    ti = context["ti"]
    rows = [ti.xcom_pull(task_ids=t, key="result") or {"scenario": t, "status": "NO RESULT", "path": "",
                                                        "ms": None, "next": "-", "detail": "task did not report"}
            for t in TASKS]
    lines = [f"  {'SCENARIO':<24} {'PATH':<22} {'TIME':>10}  {'RESULT':<12} DETAIL"]
    for r in rows:
        lines.append(f"  {r['scenario']:<24} {r['path'][:22]:<22} "
                     f"{(str(r['ms']) + ' ms') if r['ms'] is not None else '-':>10}  {r['status']:<12} {r['detail']}")
    log.info("[DB-TEST] SUMMARY - LAYER 3 CALENDAR DB\n" + "\n".join(lines))
    bad = [r for r in rows if r["status"] in ("FAIL", "NO RESULT")]
    out = log.error if bad else log.warning
    out(BAR)
    out("██  >>> LAYER 3 CALENDAR DB RESULT <<<   " + "   ".join(
        f"{s} {sum(1 for r in rows if r['status'] == s)}"
        for s in ("PASS", "FAIL", "CHECK", "NOT TESTED", "SKIPPED", "NO RESULT") if any(r["status"] == s for r in rows)))
    out(BAR)


with DAG(
    dag_id=DAG_ID,
    schedule=None,                    # run it with Trigger, after deleting the Variables listed by db_preconditions
    start_date=START_DATE,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["calendar-test", "cache-layer-test", "db"],
    doc_md=__doc__,
    default_args={"retries": 0},
) as dag:
    tasks = [PythonOperator(task_id=t, python_callable=globals()[t],
                            trigger_rule="all_success" if i == 0 else "all_done")
             for i, t in enumerate(TASKS)]
    final = PythonOperator(task_id="summary", python_callable=summary, trigger_rule="all_done")
    for a, b in zip(tasks, tasks[1:] + [final]):
        a >> b


if __name__ == "__main__":
    dag.test()
