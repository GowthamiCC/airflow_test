"""
CALENDAR CACHE - LAYER 1: RAM TEST   (plugin code NOT changed)

DAG name to search:  calendar_cache_ram_test
  * runs once automatically after deploy, click "Trigger" to run it again
  * one task per scenario -> each has its own box in the Grid and its own log
  * last task "summary" -> one table with every result
  * scheduler not starting runs? run it without the scheduler, from any Airflow pod:
        airflow dags test calendar_cache_ram_test
    (all tasks then run one after another in that one process; each task starts with
     empty RAM, so the results mean the same)

The plugin's RAM cache (_PROCESS_CACHE) lives inside ONE running process. Every task here runs
in a new pod, so it starts with empty RAM; each task sets up the RAM state it needs itself.
This DAG changes nothing outside its own pod: it never writes the Variable or the DB.
(If the shared Variable happens to be expired, the plugin refreshes it from the DB, exactly
as it would for a real DAG.)

Order inside the plugin:  RAM  ->  back-off  ->  Airflow Variable  ->  lock  ->  calendar DB

  task                    what the task does                          expected
  ram_empty               first call in a new pod                     RAM not used -> next layer
                                                                       (Variable or DB); RAM filled
  ram_fresh               call, then call again                       2nd call from RAM: no Variable
                                                                       read, no DB call, same next run
  ram_expiry_time         call, then read the RAM entry               RAM expiry = max(fetched_at + TTL,
                                                                       now + 60 s)
  ram_stale               call, move the RAM expiry into the past,    RAM skipped -> reads the Variable,
                          call again                                   RAM filled again
  ram_separate_keys       fill RAM for run calendar only, then ask    not from RAM: run-only and
                          for run + exclude (and the reverse)          run + exclude have separate entries
  ram_ignores_dag_ttl     fill RAM with the normal plugin, then ask   code predicts: answered from RAM
                          with cache_ttl_seconds=1 after 2 s           anyway - RAM does not check the
                                                                       calling DAG's own TTL (known risk)

Proof of the path comes from the plugin's own log lines:
  "Cache refreshed from variable" = Variable    "Invoking GET_RUN_DATES" = DB    none = RAM
and from reading the RAM entry (_PROCESS_CACHE) before and after each call.
"""
from datetime import datetime, timezone
import logging
import threading
import time

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

# ---- your calendar plugin: plugins/custom_calendar_timetable.py (not changed) ----
import custom_calendar_timetable as calendar_plugin
from custom_calendar_timetable import CustomCalendarTimetable

# ====================== FILL IN HERE ======================
RUN_CALENDAR = ""                 # a calendar that HAS future dates, e.g. "prf_nyse_business_next_day"
EXCLUDE_CALENDAR = None           # e.g. "nyse_holidays"; needed for ram_separate_keys, else that task skips
# ==========================================================

DAG_ID = "calendar_cache_ram_test"
START_DATE = datetime(2026, 12, 1, tzinfo=timezone.utc)
log = logging.getLogger("airflow.task")
BAR = "█" * 100
TASKS = ["ram_empty", "ram_fresh", "ram_expiry_time", "ram_stale", "ram_separate_keys", "ram_ignores_dag_ttl"]

MARKS = (("Skipping GET_RUN_DATES", "BACKOFF"), ("Ignoring invalid metadata cache", "INVALID"),
         ("Cache refreshed from variable", "VARIABLE"), ("already in progress", "LOCK-BUSY"),
         ("Invoking GET_RUN_DATES", "DB"), ("returned no data", "0-ROWS"))


# ------------------------------------------------------------------ helpers
def _use_task_safe_airflow_access(module):
    """Inside a task Airflow 3 blocks airflow.models.Variable.set ("Session must be set before!").
    For THIS test process only, point the plugin module at the task-safe airflow.sdk versions, so the
    plugin can refresh an expired Variable from inside a task like it does in the scheduler."""
    from airflow.sdk import Variable as SdkVariable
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


def _plugin(**extra):
    if not RUN_CALENDAR.strip():
        raise ValueError("Fill RUN_CALENDAR at the top of the file (a calendar that has future dates)")
    _use_task_safe_airflow_access(calendar_plugin)
    if not extra:
        _clean_start()
    return CustomCalendarTimetable(run_calendar=RUN_CALENDAR.strip(),
                                   exclude_calendar=(EXCLUDE_CALENDAR or "").strip() or None, **extra)


def _clean_start():
    """Start every task with empty RAM and no back-off for the test calendars, so each task gives the
    same result whether it runs in its own pod (scheduler) or all in one process (airflow dags test)."""
    keys = {CustomCalendarTimetable(run_calendar=RUN_CALENDAR.strip())._metadata_key()}
    if (EXCLUDE_CALENDAR or "").strip():
        keys.add(CustomCalendarTimetable(run_calendar=RUN_CALENDAR.strip(),
                                         exclude_calendar=EXCLUDE_CALENDAR.strip())._metadata_key())
    with calendar_plugin._PROCESS_CACHE_LOCK:
        for k in keys:
            calendar_plugin._PROCESS_CACHE.pop(k, None)
    with calendar_plugin._EMPTY_RESULT_BACKOFF_LOCK:
        for k in keys:
            calendar_plugin._EMPTY_RESULT_BACKOFF.pop(k, None)


def _ram(key):
    """The plugin's RAM entry for this key: None, or dict with expiry and fetched_at."""
    with calendar_plugin._PROCESS_CACHE_LOCK:
        entry = calendar_plugin._PROCESS_CACHE.get(key)
    if entry is None:
        return None
    expires_at, record = entry
    return {"expires_at": expires_at, "fetched_at": getattr(record, "fetched_at", None),
            "dates": len(getattr(record, "dates", ()) or ()), "fresh": time.time() < expires_at}


def _ram_text(st):
    if st is None:
        return "EMPTY"
    left = st["expires_at"] - time.time()
    return (f"{'FRESH' if st['fresh'] else 'EXPIRED'}  {st['dates']} dates  "
            f"{'expires in ' + _dur(left) if left > 0 else 'expired ' + _dur(-left) + ' ago'}")


def _dur(seconds):
    seconds = int(seconds)
    h, rem = divmod(abs(seconds), 3600)
    m, s = divmod(rem, 60)
    return f"{h}h {m:02d}m {s:02d}s"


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
            restriction=TimeRestriction(earliest=datetime.now(timezone.utc), latest=None, catchup=False),
        )
        nxt = str(info.run_after) if info is not None else None
    except Exception as exc:
        err = f"{type(exc).__name__}: {exc}"
    finally:
        ms = (time.perf_counter() - t0) * 1000
        plugin_log.removeHandler(cap)
    text = "\n".join(cap.lines)
    path = [name for mark, name in MARKS if mark in text] or (["RAM"] if nxt is not None else ["?"])
    return {"ms": round(ms, 1), "next": nxt, "err": err, "path": path, "lines": cap.lines}


def _report(context, scenario, steps, status, expected, detail=""):
    """Log one highlighted block per task, push the result for the summary, fail the task on FAIL."""
    out = log.error if status == "FAIL" else log.warning
    out(BAR)
    out(f"██  LAYER 1 RAM   {scenario:<22} {status}")
    out(f"██  expected : {expected}")
    for s in steps:
        out(f"██  {s['label']:<26} RAM before: {s['before']}")
        if "res" in s:
            r = s["res"]
            out(f"██  {'':<26} CALL  path {' -> '.join(r['path'])}   {r['ms']:.0f} ms   "
                f"next run: {r['next'] or r['err'] or 'NONE'}")
        out(f"██  {'':<26} RAM after : {s['after']}")
    if detail:
        out(f"██  detail   : {detail}")
    out(BAR)
    for s in steps:
        if "res" in s:
            log.info(f"[RAM-TEST] {scenario} / {s['label']} plugin log lines:\n  "
                     + "\n  ".join(s["res"]["lines"] or ["(none - answered from RAM)"]))
    last = next((s["res"] for s in reversed(steps) if "res" in s), {})
    context["ti"].xcom_push(key="result", value={
        "scenario": scenario, "status": status, "path": " -> ".join(last.get("path", [])),
        "ms": last.get("ms"), "next": last.get("next") or last.get("err"), "detail": detail})
    if status == "FAIL":
        raise RuntimeError(f"{scenario}: {detail or expected}")


def _step(label, key, tt=None):
    before = _ram_text(_ram(key))
    res = _call(tt) if tt is not None else None
    s = {"label": label, "before": before, "after": _ram_text(_ram(key))}
    if res is not None:
        s["res"] = res
    return s


# ------------------------------------------------------------------ scenarios
def ram_empty(**context):
    tt = _plugin(); key = tt._metadata_key()
    s = _step("1 first call in new pod", key, tt)
    ok = s["before"] == "EMPTY" and "RAM" not in s["res"]["path"] and s["res"]["next"] and s["after"] != "EMPTY"
    _report(context, "ram_empty", [s], "PASS" if ok else "FAIL",
            "RAM empty -> plugin goes to the next layer (Variable or DB), then fills RAM",
            f"next layer used: {' -> '.join(s['res']['path'])}")


def ram_fresh(**context):
    tt = _plugin(); key = tt._metadata_key()
    s1 = _step("1 fill RAM", key, tt)
    s2 = _step("2 call again", key, tt)
    ok = s2["res"]["path"] == ["RAM"] and s2["res"]["next"] == s1["res"]["next"] and s2["res"]["next"]
    _report(context, "ram_fresh", [s1, s2], "PASS" if ok else "FAIL",
            "2nd call answered from RAM: no plugin log lines, same next run, fastest",
            f"1st call {s1['res']['ms']:.0f} ms via {' -> '.join(s1['res']['path'])}, "
            f"2nd call {s2['res']['ms']:.0f} ms via {' -> '.join(s2['res']['path'])}")


def ram_expiry_time(**context):
    tt = _plugin(); key = tt._metadata_key()
    s = _step("1 fill RAM", key, tt)
    st = _ram(key)
    ttl = tt._ttl_seconds("calendar_cache_ttl_seconds", tt.cache_ttl_seconds,
                          calendar_plugin._DEFAULT_CACHE_TTL_SECONDS)
    grace = getattr(calendar_plugin, "_RAM_CACHE_GRACE_SECONDS", 60)
    if not st or st["fetched_at"] is None:
        _report(context, "ram_expiry_time", [s], "FAIL", "RAM entry with fetched_at", "no RAM entry after the call")
        return
    want = max(st["fetched_at"] + ttl, time.time() + grace)
    diff = abs(st["expires_at"] - want)
    ok = diff <= grace + 5          # 'now + 60 s' was taken a moment earlier, inside the plugin
    _report(context, "ram_expiry_time", [s], "PASS" if ok else "FAIL",
            f"RAM expiry = max(fetched_at + TTL, now + {grace} s)",
            f"TTL {ttl} s; dates fetched {_dur(time.time() - st['fetched_at'])} ago; "
            f"RAM keeps them {_dur(st['expires_at'] - time.time())} more "
            f"(until {datetime.fromtimestamp(st['expires_at'], timezone.utc):%Y-%m-%d %H:%M:%S} UTC)")


def ram_stale(**context):
    tt = _plugin(); key = tt._metadata_key()
    s1 = _step("1 fill RAM", key, tt)
    with calendar_plugin._PROCESS_CACHE_LOCK:
        expires_at, record = calendar_plugin._PROCESS_CACHE[key]
        calendar_plugin._PROCESS_CACHE[key] = (time.time() - 1, record)      # expiry moved into the past
    s2 = _step("2 RAM expiry set to past", key)
    s3 = _step("3 call again", key, tt)
    ok = "RAM" not in s3["res"]["path"] and "VARIABLE" in s3["res"]["path"] and s3["after"].startswith("FRESH")
    _report(context, "ram_stale", [s1, s2, s3], "PASS" if ok else "FAIL",
            "expired RAM entry is skipped -> plugin reads the Variable (or DB if that is expired too), "
            "RAM filled again", f"after expiry the plugin used: {' -> '.join(s3['res']['path'])}")


def ram_separate_keys(**context):
    if not (EXCLUDE_CALENDAR or "").strip():
        log.warning("[RAM-TEST] ram_separate_keys skipped: set EXCLUDE_CALENDAR at the top of the file")
        context["ti"].xcom_push(key="result", value={"scenario": "ram_separate_keys", "status": "SKIPPED",
                                                     "path": "", "ms": None, "next": None,
                                                     "detail": "EXCLUDE_CALENDAR not set"})
        return
    _use_task_safe_airflow_access(calendar_plugin)
    _clean_start()
    run_only = CustomCalendarTimetable(run_calendar=RUN_CALENDAR.strip())
    both = CustomCalendarTimetable(run_calendar=RUN_CALENDAR.strip(), exclude_calendar=EXCLUDE_CALENDAR.strip())
    k1, k2 = run_only._metadata_key(), both._metadata_key()
    s1 = _step(f"1 fill RAM: run only", k1, run_only)
    s2 = _step(f"2 ask: run + exclude", k2, both)
    s3 = _step(f"3 ask: run only again", k1, run_only)
    ok = k1 != k2 and s2["res"]["path"] != ["RAM"] and s3["res"]["path"] == ["RAM"]
    _report(context, "ram_separate_keys", [s1, s2, s3], "PASS" if ok else "FAIL",
            "run + exclude NOT answered from the run-only RAM entry; run-only still is",
            f"keys: {k1} | {k2}")


def ram_ignores_dag_ttl(**context):
    normal = _plugin(); key = normal._metadata_key()
    s1 = _step("1 fill RAM (normal TTL)", key, normal)
    time.sleep(2)
    short = _plugin(cache_ttl_seconds=1)        # a DAG that wants dates no older than 1 s
    s2 = _step("2 ask with TTL 1 s", key, short)
    confirmed = s2["res"]["path"] == ["RAM"]
    _report(context, "ram_ignores_dag_ttl", [s1, s2], "RISK CONFIRMED" if confirmed else "RISK NOT SEEN",
            "code predicts: answered from RAM although the dates are older than this DAG's 1 s TTL",
            "RAM only checks the expiry stored by whoever filled it, not the calling DAG's cache_ttl_seconds"
            if confirmed else f"plugin used {' -> '.join(s2['res']['path'])} - the DAG's TTL was honoured")


def summary(**context):
    ti = context["ti"]
    rows = []
    for t in TASKS:
        r = ti.xcom_pull(task_ids=t, key="result") or {"scenario": t, "status": "NO RESULT", "path": "",
                                                        "ms": None, "next": None, "detail": "task did not report"}
        rows.append(r)
    lines = [f"  {'SCENARIO':<22} {'PATH (last call)':<24} {'TIME':>8}  {'NEXT RUN':<27} RESULT"]
    for r in rows:
        lines.append(f"  {r['scenario']:<22} {r['path'][:24]:<24} "
                     f"{(str(r['ms']) + ' ms') if r['ms'] is not None else '-':>8}  "
                     f"{str(r['next'] or '-')[:27]:<27} {r['status']}")
    log.info("[RAM-TEST] SUMMARY - LAYER 1 RAM\n" + "\n".join(lines))
    bad = [r for r in rows if r["status"] in ("FAIL", "NO RESULT")]
    out = log.error if bad else log.warning
    out(BAR)
    out(f"██  >>> LAYER 1 RAM RESULT <<<   " + "   ".join(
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
    for a, b in zip(tasks + [final], tasks[1:] + [final]):
        if a is not b:
            a >> b


if __name__ == "__main__":
    dag.test()           # python calendar_cache_ram_test.py  -> same as: airflow dags test calendar_cache_ram_test
