"""
CALENDAR CACHE - LAYER 1: RAM TEST, PART 2 (tricky cases)   (plugin code NOT changed)

DAG name to search:  calendar_cache_ram_test_2
  * runs once automatically after deploy, click "Trigger" to run it again
  * one task per scenario, each with its own box in the Grid and its own log; "summary" at the end
  * scheduler not starting runs?  airflow dags test calendar_cache_ram_test_2   (from any Airflow pod)

Every result comes from calling the plugin exactly as the scheduler does (next_dagrun_info).
What the test changes:
  * RAM (_PROCESS_CACHE) and back-off in its OWN pod only - gone when the task ends
  * Airflow Variables ONLY for dummy calendar names starting with DUMMY_PREFIX (zz_cachetest_...),
    which do not exist in the calendar DB; each task deletes its dummy Variables at the end
  * ram_holds_stale_fallback briefly holds the plugin's advisory lock for a dummy calendar
Your real calendars' cache Variables and the calendar DB are only READ.

  task                          situation                                   expected / risk
  ram_grace_period              Variable has only seconds left when RAM     RAM keeps the dates 60 s (grace),
                                is filled                                   not just the seconds left
  ram_after_variable_update     RAM filled, then the Variable gets NEW      RISK: RAM keeps returning the OLD
                                dates (another scheduler refreshed)         dates until its own expiry (~24 h)
  ram_calendar_runs_out         cached dates all in the past, cache fresh   RISK: no next run, and no error or
                                (calendar not loaded for the new period)    warning logged, until cache expires
  ram_empty_date_list           Variable holds a valid record with          RISK: accepted and cached; no run,
                                "dates": []                                 no error, no back-off for 24 h
  ram_unsorted_dates            Variable dates out of order + duplicates    RISK: plugin takes the first future
                                                                            date in LIST order, not the earliest
  ram_blank_vs_none_exclude     exclude_calendar="" vs exclude_calendar=None RISK: same RAM key, so whichever
                                                                            fills RAM first decides both
  ram_shared_across_run_times   same calendar, different run_time/timezone  one shared RAM entry, but each DAG
                                                                            gets its own run time
  ram_holds_stale_fallback      cache expired + refresh lock busy           old dates returned and kept in RAM
                                                                            for 60 s, then it retries
  ram_shared_list_mutation      caller changes the dates object it got      RAM copy must stay unchanged
  ram_large_calendar            ~5,000 cached dates                         RAM lookup time vs a small calendar
"""
from datetime import date, datetime, timedelta, timezone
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
RUN_CALENDAR = ""                 # a REAL calendar with future dates, e.g. "prf_nyse_business_next_day"
DUMMY_PREFIX = "zz_cachetest"     # dummy calendar names start with this; they must NOT exist in the DB
# ==========================================================

DAG_ID = "calendar_cache_ram_test_2"
START_DATE = datetime(2026, 12, 1, tzinfo=timezone.utc)
log = logging.getLogger("airflow.task")
BAR = "█" * 100
TASKS = ["ram_grace_period", "ram_after_variable_update", "ram_calendar_runs_out", "ram_empty_date_list",
         "ram_unsorted_dates", "ram_blank_vs_none_exclude", "ram_shared_across_run_times",
         "ram_holds_stale_fallback", "ram_shared_list_mutation", "ram_large_calendar"]

MARKS = (("Skipping GET_RUN_DATES", "BACKOFF"), ("Ignoring invalid metadata cache", "INVALID"),
         ("Cache refreshed from variable", "VARIABLE"), ("already in progress", "LOCK-BUSY"),
         ("Invoking GET_RUN_DATES", "DB"), ("returned no data", "0-ROWS"),
         ("Unable to refresh calendar", "DB-ERROR"))


# ------------------------------------------------------------------ helpers
def _sdk_variable():
    from airflow.sdk import Variable as SdkVariable
    return SdkVariable


def _use_task_safe_airflow_access(module):
    """Inside a task Airflow 3 blocks airflow.models.Variable.set ("Session must be set before!").
    For THIS test process only, point the plugin module at the task-safe airflow.sdk versions."""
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


def _real():
    if not RUN_CALENDAR.strip():
        raise ValueError("Fill RUN_CALENDAR at the top of the file (a real calendar with future dates)")
    return RUN_CALENDAR.strip()


def _dummy(name, **extra):
    _use_task_safe_airflow_access(calendar_plugin)
    tt = CustomCalendarTimetable(run_calendar=f"{DUMMY_PREFIX}_{name}", **extra)
    _reset(tt._metadata_key())
    return tt


def _reset(key):
    with calendar_plugin._PROCESS_CACHE_LOCK:
        calendar_plugin._PROCESS_CACHE.pop(key, None)
    with calendar_plugin._EMPTY_RESULT_BACKOFF_LOCK:
        calendar_plugin._EMPTY_RESULT_BACKOFF.pop(key, None)


def _write_cache(key, dates, fetched_at):
    _sdk_variable().set(key, json.dumps({"version": calendar_plugin._CACHE_FORMAT_VERSION,
                                         "fetched_at": fetched_at,
                                         "dates": [d.isoformat() for d in dates]}))


def _drop_cache(key):
    _reset(key)
    SdkVariable = _sdk_variable()
    if hasattr(SdkVariable, "delete"):
        try:
            SdkVariable.delete(key)
        except Exception:
            log.info(f"[RAM-TEST-2] could not delete dummy Variable {key} (harmless; delete it in Admin -> Variables)")


def _ram(key):
    with calendar_plugin._PROCESS_CACHE_LOCK:
        entry = calendar_plugin._PROCESS_CACHE.get(key)
    if entry is None:
        return None
    expires_at, record = entry
    return {"expires_at": expires_at, "fetched_at": record.fetched_at, "dates": record.dates,
            "left": expires_at - time.time()}


def _ram_text(key):
    st = _ram(key)
    if st is None:
        return "EMPTY"
    return (f"{'FRESH' if st['left'] > 0 else 'EXPIRED'}  {len(st['dates'])} dates  "
            f"{'expires in ' + _dur(st['left']) if st['left'] > 0 else 'expired'}")


def _dur(seconds):
    seconds = int(seconds)
    h, rem = divmod(abs(seconds), 3600)
    m, s = divmod(rem, 60)
    return f"{h}h {m:02d}m {s:02d}s"


class _Capture(logging.Handler):
    def __init__(self):
        super().__init__(logging.INFO)
        self.lines, self.levels, self.thread = [], [], threading.get_ident()

    def emit(self, record):
        if record.thread == self.thread:
            self.lines.append(record.getMessage())
            self.levels.append(record.levelno)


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
            restriction=TimeRestriction(earliest=datetime.now(timezone.utc), latest=None, catchup=False),
        )
        nxt = info.run_after if info is not None else None
    except Exception as exc:
        err = f"{type(exc).__name__}: {exc}"
    finally:
        ms = (time.perf_counter() - t0) * 1000
        plugin_log.removeHandler(cap)
    text = "\n".join(cap.lines)
    path = [name for mark, name in MARKS if mark in text] or (["RAM"] if err is None else ["?"])
    warned = any(lvl >= logging.WARNING for lvl in cap.levels)
    return {"ms": round(ms, 1), "next": nxt, "err": err, "path": path, "lines": cap.lines, "warned": warned}


def _day(nxt, tt):
    if nxt is None:
        return None
    import pendulum
    return pendulum.instance(nxt).in_timezone(tt._tz).date()


def _report(context, scenario, steps, status, expected, detail=""):
    out = log.error if status == "FAIL" else log.warning
    out(BAR)
    out(f"██  LAYER 1 RAM (part 2)   {scenario:<28} {status}")
    out(f"██  expected : {expected}")
    for s in steps:
        if "note" in s:
            out(f"██  {s['label']:<30} {s['note']}")
            continue
        r = s["res"]
        out(f"██  {s['label']:<30} RAM before: {s['before']}")
        out(f"██  {'':<30} CALL  path {' -> '.join(r['path'])}   {r['ms']:.1f} ms   "
            f"next run: {r['next'] or r['err'] or 'NONE'}")
        out(f"██  {'':<30} RAM after : {s['after']}")
    if detail:
        out(f"██  detail   : {detail}")
    out(BAR)
    for s in steps:
        if "res" in s:
            log.info(f"[RAM-TEST-2] {scenario} / {s['label']} plugin log lines:\n  "
                     + "\n  ".join(s["res"]["lines"] or ["(none - answered from RAM)"]))
    last = next((s["res"] for s in reversed(steps) if "res" in s), {})
    context["ti"].xcom_push(key="result", value={
        "scenario": scenario, "status": status, "path": " -> ".join(last.get("path", [])),
        "ms": last.get("ms"), "next": str(last.get("next") or last.get("err") or "NONE"), "detail": detail})
    if status == "FAIL":
        raise RuntimeError(f"{scenario}: {detail or expected}")


def _step(label, tt):
    key = tt._metadata_key()
    before = _ram_text(key)
    res = _call(tt)
    return {"label": label, "before": before, "res": res, "after": _ram_text(key)}


def _note(label, text):
    return {"label": label, "note": text}


def risk(confirmed):
    return "RISK CONFIRMED" if confirmed else "RISK NOT SEEN"


TODAY = date.today()


# ------------------------------------------------------------------ scenarios
def ram_grace_period(**context):
    tt = _dummy("grace", cache_ttl_seconds=30)
    key = tt._metadata_key()
    try:
        _write_cache(key, [TODAY + timedelta(days=d) for d in (3, 10)], time.time() - 25)   # 5 s of TTL left
        s1 = _step("1 Variable has ~5 s left", tt)
        st = _ram(key)
        left = st["left"] if st else 0
        grace = getattr(calendar_plugin, "_RAM_CACHE_GRACE_SECONDS", 60)
        ok = s1["res"]["path"] == ["VARIABLE"] and grace - 5 <= left <= grace + 1
        _report(context, "ram_grace_period", [s1], "PASS" if ok else "FAIL",
                f"RAM keeps the dates for the {grace} s grace period, not only the ~5 s the Variable had left",
                f"RAM expires in {left:.0f} s")
    finally:
        _drop_cache(key)


def ram_after_variable_update(**context):
    tt = _dummy("update")
    key = tt._metadata_key()
    try:
        old = [TODAY + timedelta(days=d) for d in (5, 12)]
        new = [TODAY + timedelta(days=d) for d in (2, 9)]
        _write_cache(key, old, time.time())
        s1 = _step("1 fill RAM (old dates)", tt)
        _write_cache(key, new, time.time())
        s2 = _note("2 Variable updated", f"new first date {new[0]} (old first date {old[0]})")
        s3 = _step("3 call again", tt)
        got = _day(s3["res"]["next"], tt)
        left = (_ram(key) or {}).get("left", 0)
        _report(context, "ram_after_variable_update", [s1, s2, s3], risk(s3["res"]["path"] == ["RAM"] and got == old[0]),
                "code predicts: RAM keeps returning the OLD dates until its own expiry",
                f"next run on {got} (old {old[0]}, new {new[0]}); RAM keeps the old dates {_dur(left)} more")
    finally:
        _drop_cache(key)


def ram_calendar_runs_out(**context):
    tt = _dummy("runs_out")
    key = tt._metadata_key()
    try:
        _write_cache(key, [TODAY - timedelta(days=d) for d in (30, 10, 1)], time.time())   # all in the past
        s1 = _step("1 cache fresh, dates all past", tt)
        r = s1["res"]
        silent = r["next"] is None and r["err"] is None and not r["warned"]
        _report(context, "ram_calendar_runs_out", [s1], risk(silent),
                "code predicts: no next run, with no error and no warning logged, until the cache expires",
                ("no next run and nothing logged at WARNING or ERROR - a DAG on this calendar silently stops "
                 f"until the cache expires ({_dur((_ram(key) or {}).get('left', 0))})") if silent else
                f"next={r['next']} err={r['err']} warned={r['warned']}")
    finally:
        _drop_cache(key)


def ram_empty_date_list(**context):
    tt = _dummy("empty_list")
    key = tt._metadata_key()
    try:
        _write_cache(key, [], time.time())
        s1 = _step("1 Variable dates = []", tt)
        st = _ram(key)
        with calendar_plugin._EMPTY_RESULT_BACKOFF_LOCK:
            backoff = key in calendar_plugin._EMPTY_RESULT_BACKOFF
        accepted = "INVALID" not in s1["res"]["path"] and st is not None and len(st["dates"]) == 0
        _report(context, "ram_empty_date_list", [s1], risk(accepted and s1["res"]["next"] is None),
                "code predicts: the empty list is accepted and cached; no run, no error, no back-off",
                f"accepted as valid: {'yes' if accepted else 'no'}; cached in RAM for "
                f"{_dur(st['left']) if st else '-'}; back-off set: {'yes' if backoff else 'no'}; "
                f"error raised: {'yes' if s1['res']['err'] else 'no'}")
    finally:
        _drop_cache(key)


def ram_unsorted_dates(**context):
    tt = _dummy("unsorted")
    key = tt._metadata_key()
    try:
        dates = [TODAY + timedelta(days=d) for d in (10, 3, 3, 7)]
        _write_cache(key, dates, time.time())
        s1 = _step("1 dates out of order", tt)
        got = _day(s1["res"]["next"], tt)
        earliest = min(dates)
        _report(context, "ram_unsorted_dates", [s1], risk(got is not None and got != earliest),
                f"code predicts: the plugin takes the first future date in list order ({dates[0]}), "
                f"not the earliest ({earliest})",
                f"cached order {', '.join(map(str, dates))}; next run on {got}; earliest is {earliest}")
    finally:
        _drop_cache(key)


def ram_blank_vs_none_exclude(**context):
    _use_task_safe_airflow_access(calendar_plugin)
    blank = CustomCalendarTimetable(run_calendar=_real(), exclude_calendar="")
    none = CustomCalendarTimetable(run_calendar=_real(), exclude_calendar=None)
    k1, k2 = blank._metadata_key(), none._metadata_key()
    _reset(k1); _reset(k2)
    s1 = _step('1 fill RAM: exclude=""', blank)
    s2 = _step("2 ask: exclude=None", none)
    shared = k1 == k2 and s2["res"]["path"] == ["RAM"]
    _report(context, "ram_blank_vs_none_exclude", [s1, s2], risk(shared),
            'code predicts: "" and None share one RAM key, so whichever fills RAM first decides both '
            '(the plugin sends \'\' to SQL for one and NULL for the other)',
            f"keys: {k1} | {k2} ({'same' if k1 == k2 else 'different'}). Check in the calendar DB whether "
            f"GET_RUN_DATES('{_real()}', '') and GET_RUN_DATES('{_real()}', NULL) return the same dates")
    _reset(k1)


def ram_shared_across_run_times(**context):
    _use_task_safe_airflow_access(calendar_plugin)
    a = CustomCalendarTimetable(run_calendar=_real())
    b = CustomCalendarTimetable(run_calendar=_real(), run_time="21:40", timezone_name="Asia/Kolkata")
    _reset(a._metadata_key())
    s1 = _step("1 fill RAM: default 00:00", a)
    s2 = _step("2 ask: 21:40 Asia/Kolkata", b)
    same_key = a._metadata_key() == b._metadata_key()
    ok = same_key and s2["res"]["path"] == ["RAM"] and s1["res"]["next"] and s2["res"]["next"] \
        and s1["res"]["next"] != s2["res"]["next"]
    _report(context, "ram_shared_across_run_times", [s1, s2], "PASS" if ok else "FAIL",
            "one shared RAM entry (same dates), but each DAG gets its own run time",
            f"next runs: {s1['res']['next']} (00:00 default tz) | {s2['res']['next']} (21:40 Asia/Kolkata)")
    _reset(a._metadata_key())


def ram_holds_stale_fallback(**context):
    tt = _dummy("stale_fallback", cache_ttl_seconds=60)
    key = tt._metadata_key()
    if not hasattr(tt, "_lock_id"):
        log.warning("[RAM-TEST-2] ram_holds_stale_fallback skipped: the plugin has no _lock_id()")
        context["ti"].xcom_push(key="result", value={"scenario": "ram_holds_stale_fallback", "status": "SKIPPED",
                                                     "path": "", "ms": None, "next": "-", "detail": "no _lock_id"})
        return
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    conn = None
    try:
        old = [TODAY + timedelta(days=d) for d in (4, 11)]
        _write_cache(key, old, time.time() - 3600)          # older than its 60 s TTL -> expired
        conn = PostgresHook(postgres_conn_id=tt.postgres_conn_id).get_conn()
        conn.autocommit = True
        conn.cursor().execute("SELECT pg_advisory_lock(%s)", (tt._lock_id(),))   # "another scheduler is refreshing"
        s1 = _step("1 expired + lock busy", tt)
        left = (_ram(key) or {}).get("left", 0)
        s2 = _step("2 call again within 60 s", tt)
        ok = ("LOCK-BUSY" in s1["res"]["path"] and _day(s1["res"]["next"], tt) == old[0]
              and s2["res"]["path"] == ["RAM"] and 0 < left <= 61)
        _report(context, "ram_holds_stale_fallback", [s1, s2], "PASS" if ok else "FAIL",
                "old dates returned while another process refreshes, kept in RAM for 60 s, then it retries",
                f"old dates kept in RAM for {left:.0f} s")
    finally:
        if conn is not None:
            try:
                conn.cursor().execute("SELECT pg_advisory_unlock(%s)", (tt._lock_id(),))
            finally:
                conn.close()
        _drop_cache(key)


def ram_shared_list_mutation(**context):
    _use_task_safe_airflow_access(calendar_plugin)
    tt = CustomCalendarTimetable(run_calendar=_real())
    key = tt._metadata_key()
    _reset(key)
    s1 = _step("1 fill RAM", tt)
    got = tt._calendar_dates()
    kind = type(got).__name__
    before = tuple(_ram(key)["dates"])
    try:
        got.append(date(1999, 1, 1))                 # what a careless caller might do
        changed = "list was changed"
    except AttributeError:
        changed = f"cannot be changed ({kind} is read-only)"
    after = tuple(_ram(key)["dates"])
    s2 = _note("2 caller changes its copy", changed)
    s3 = _step("3 call again", tt)
    ok = after == before and s3["res"]["next"] == s1["res"]["next"]
    _report(context, "ram_shared_list_mutation", [s1, s2, s3], "PASS" if ok else "FAIL",
            "the RAM copy stays unchanged when a caller changes what it was given",
            f"plugin returns a {kind}; RAM dates {'unchanged' if after == before else 'CHANGED'}")
    _reset(key)


def ram_large_calendar(**context):
    big = _dummy("large")
    key = big._metadata_key()
    _use_task_safe_airflow_access(calendar_plugin)
    small = CustomCalendarTimetable(run_calendar=_real())
    _reset(small._metadata_key())
    try:
        dates = [TODAY - timedelta(days=4000) + timedelta(days=i) for i in range(5000)]   # most in the past
        _write_cache(key, dates, time.time())
        s3 = _step("1 small real calendar: fill", small)
        s4 = _step("2 small real calendar: RAM hit", small)
        s1 = _step("3 large: fill RAM (5,000 dates)", big)
        s2 = _step("4 large: RAM hit", big)
        ratio = s2["res"]["ms"] / max(s4["res"]["ms"], 0.01)
        ok = s2["res"]["path"] == ["RAM"] and s2["res"]["ms"] < 100
        _report(context, "ram_large_calendar", [s3, s4, s1, s2], "PASS" if ok else "FAIL",
                "RAM lookups stay fast even for a large calendar (under 100 ms)",
                f"RAM hit: {s2['res']['ms']:.1f} ms for 5,000 dates vs {s4['res']['ms']:.1f} ms for the real "
                f"calendar ({len(_ram(small._metadata_key())['dates'])} dates), {ratio:.0f}x; "
                f"the plugin scans dates from the start on every call")
    finally:
        _drop_cache(key)
        _reset(small._metadata_key())


def summary(**context):
    ti = context["ti"]
    rows = [ti.xcom_pull(task_ids=t, key="result") or {"scenario": t, "status": "NO RESULT", "path": "",
                                                        "ms": None, "next": "-", "detail": "task did not report"}
            for t in TASKS]
    lines = [f"  {'SCENARIO':<28} {'PATH (last call)':<20} {'TIME':>9}  {'NEXT RUN':<27} RESULT"]
    for r in rows:
        lines.append(f"  {r['scenario']:<28} {r['path'][:20]:<20} "
                     f"{(str(r['ms']) + ' ms') if r['ms'] is not None else '-':>9}  "
                     f"{str(r['next'])[:27]:<27} {r['status']}")
    log.info("[RAM-TEST-2] SUMMARY - LAYER 1 RAM, PART 2\n" + "\n".join(lines))
    bad = [r for r in rows if r["status"] in ("FAIL", "NO RESULT")]
    out = log.error if bad else log.warning
    out(BAR)
    out("██  >>> LAYER 1 RAM, PART 2 RESULT <<<   " + "   ".join(
        f"{s} {sum(1 for r in rows if r['status'] == s)}"
        for s in ("PASS", "FAIL", "RISK CONFIRMED", "RISK NOT SEEN", "SKIPPED", "NO RESULT")
        if any(r["status"] == s for r in rows)))
    for r in rows:
        if r["status"] not in ("PASS", "SKIPPED"):
            out(f"██  {r['status']:<15} {r['scenario']}: {r['detail']}")
    out(BAR)


with DAG(
    dag_id=DAG_ID,
    schedule="@once",                 # runs once on deploy; click Trigger to run again
    start_date=START_DATE,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["calendar-test", "cache-layer-test", "ram"],
    doc_md=__doc__,
    default_args={"retries": 0},
) as dag:
    tasks = [PythonOperator(task_id=t, python_callable=globals()[t],
                            trigger_rule="all_success" if i == 0 else "all_done")   # one failure does not stop the rest
             for i, t in enumerate(TASKS)]
    final = PythonOperator(task_id="summary", python_callable=summary, trigger_rule="all_done")
    for a, b in zip(tasks, tasks[1:] + [final]):
        a >> b


if __name__ == "__main__":
    dag.test()
