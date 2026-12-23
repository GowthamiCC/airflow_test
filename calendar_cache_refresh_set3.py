"""
CALENDAR CACHE REFRESH TEST  -  when does a running process pick up a changed calendar?   (plugin NOT changed)

DAG name to search:  calendar_cache_refresh_test
  * runs once automatically after deploy, click "Trigger" to run it again
  * scheduler not starting runs?  airflow dags test calendar_cache_refresh_test   (from any Airflow pod)

The question: after the calendar is fixed and its cache Variable is refreshed (or deleted), does a process
that already has the dates in RAM - like a running scheduler - see the change?

A dummy calendar (DUMMY_PREFIX..., not in the calendar DB) is used, so no real cache is touched:
  "old dates" A  = what the process cached first
  "new dates" B  = the calendar after the fix, written into the Variable (as a refresh would)

  task                         plays the part of                       expected
  same_process_keeps_old       running scheduler; calendar fixed and    still returns OLD dates A from RAM
                               Variable refreshed meanwhile             (the fix is NOT seen)
  same_process_after_delete    running scheduler; Variable DELETED      still returns OLD dates A from RAM
                               to force a refresh                       (deleting does NOT help a running process)
  new_process_gets_new         scheduler RESTARTED (new process,        reads the Variable -> NEW dates B
                               empty RAM)                               (restart picks up the fix)
  after_ram_expiry_gets_new    running scheduler that WAITS until its   RAM expires -> reads the Variable ->
                               RAM entry expires (short TTL, ~65 s)     NEW dates B (waiting also works)
  summary                      one table; deletes the dummy Variable

Each task's log shows: RAM before/after, which layer the plugin used, and the next run (A or B).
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
DUMMY_PREFIX = "zz_cachetest"     # dummy calendar name prefix; must NOT exist in the calendar DB
# ==========================================================

DAG_ID = "calendar_cache_refresh_test"
START_DATE = datetime(2026, 12, 1, tzinfo=timezone.utc)
log = logging.getLogger("airflow.task")
BAR = "█" * 100
CAL = f"{DUMMY_PREFIX}_refresh"
TODAY = date.today()
OLD = [TODAY + timedelta(days=d) for d in (6, 13)]     # A: before the fix
NEW = [TODAY + timedelta(days=d) for d in (2, 9)]      # B: after the fix
TASKS = ["same_process_keeps_old", "same_process_after_delete", "new_process_gets_new",
         "after_ram_expiry_gets_new"]
MARKS = (("Skipping GET_RUN_DATES", "BACKOFF"), ("Ignoring invalid metadata cache", "INVALID"),
         ("Cache refreshed from variable", "VARIABLE"), ("already in progress", "LOCK-BUSY"),
         ("Invoking GET_RUN_DATES", "DB"), ("returned no data", "0-ROWS"))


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


def _plugin(**extra):
    _use_task_safe_airflow_access(calendar_plugin)
    return CustomCalendarTimetable(run_calendar=CAL, **extra)


def _reset_ram(key):
    with calendar_plugin._PROCESS_CACHE_LOCK:
        calendar_plugin._PROCESS_CACHE.pop(key, None)
    with calendar_plugin._EMPTY_RESULT_BACKOFF_LOCK:
        calendar_plugin._EMPTY_RESULT_BACKOFF.pop(key, None)


def _write(key, dates):
    _sdk_variable().set(key, json.dumps({"version": calendar_plugin._CACHE_FORMAT_VERSION,
                                         "fetched_at": time.time(),
                                         "dates": [d.isoformat() for d in dates]}))


def _delete(key):
    SdkVariable = _sdk_variable()
    if hasattr(SdkVariable, "delete"):
        try:
            SdkVariable.delete(key)
            return True
        except Exception:
            return False
    return False


def _ram_text(key):
    with calendar_plugin._PROCESS_CACHE_LOCK:
        entry = calendar_plugin._PROCESS_CACHE.get(key)
    if entry is None:
        return "EMPTY"
    left = entry[0] - time.time()
    first = entry[1].dates[0] if entry[1].dates else "-"
    return f"{'FRESH' if left > 0 else 'EXPIRED'}  first date {first}  " + \
           (f"expires in {int(left)} s" if left > 0 else "expired")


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
    import pendulum
    plugin_log = getattr(calendar_plugin, "log", logging.getLogger(calendar_plugin.__name__))
    if plugin_log.getEffectiveLevel() > logging.INFO:
        plugin_log.setLevel(logging.INFO)
    cap = _Capture()
    plugin_log.addHandler(cap)
    key = tt._metadata_key()
    before = _ram_text(key)
    nxt, err = None, None
    try:
        info = tt.next_dagrun_info(
            last_automated_data_interval=None,
            restriction=TimeRestriction(earliest=datetime.now(timezone.utc), latest=None, catchup=False))
        nxt = pendulum.instance(info.run_after).in_timezone(tt._tz).date() if info is not None else None
    except Exception as exc:
        err = f"{type(exc).__name__}: {exc}"
    finally:
        plugin_log.removeHandler(cap)
    text = "\n".join(cap.lines)
    path = [n for m, n in MARKS if m in text] or (["RAM"] if err is None else ["?"])
    which = "OLD (A)" if nxt == OLD[0] else "NEW (B)" if nxt == NEW[0] else str(nxt or err or "NONE")
    return {"before": before, "after": _ram_text(key), "path": path, "next": nxt, "which": which,
            "lines": cap.lines}


def _report(context, scenario, steps, ok, expected, detail):
    status = "PASS" if ok else "FAIL"
    out = log.warning if ok else log.error
    out(BAR)
    out(f"██  CACHE REFRESH   {scenario:<28} {status}")
    out(f"██  expected : {expected}")
    for label, r in steps:
        if isinstance(r, str):
            out(f"██  {label:<34} {r}")
            continue
        out(f"██  {label:<34} RAM before: {r['before']}")
        out(f"██  {'':<34} CALL  path {' -> '.join(r['path'])}   next run: {r['next']}  = {r['which']}")
        out(f"██  {'':<34} RAM after : {r['after']}")
    out(f"██  detail   : {detail}")
    out(BAR)
    last = next(r for _, r in reversed(steps) if not isinstance(r, str))
    context["ti"].xcom_push(key="result", value={"scenario": scenario, "status": status,
                                                 "path": " -> ".join(last["path"]), "which": last["which"],
                                                 "detail": detail})
    if not ok:
        raise RuntimeError(f"{scenario}: {detail}")


# ------------------------------------------------------------------ scenarios
def same_process_keeps_old(**context):
    tt = _plugin(); key = tt._metadata_key(); _reset_ram(key)
    _write(key, OLD)
    r1 = _call(tt)
    _write(key, NEW)                                     # calendar fixed, Variable refreshed
    r2 = _call(tt)
    _report(context, "same_process_keeps_old",
            [("1 cache old dates A", r1), ("2 Variable refreshed with B", f"Variable now starts {NEW[0]}"),
             ("3 same process asks again", r2)],
            r1["which"] == "OLD (A)" and r2["which"] == "OLD (A)" and r2["path"] == ["RAM"],
            "a running process keeps the OLD dates from RAM; the refreshed Variable is not read",
            "the fix is not seen by a process that already has the dates in RAM")


def same_process_after_delete(**context):
    tt = _plugin(); key = tt._metadata_key(); _reset_ram(key)
    _write(key, OLD)
    r1 = _call(tt)
    deleted = _delete(key)                               # "delete the Variable to force a refresh"
    r2 = _call(tt)
    _write(key, NEW)                                     # leave B in the Variable for the next tasks
    _report(context, "same_process_after_delete",
            [("1 cache old dates A", r1),
             ("2 Variable deleted", "deleted" if deleted else "could not delete (this Airflow has no delete)"),
             ("3 same process asks again", r2)],
            r1["which"] == "OLD (A)" and r2["which"] == "OLD (A)" and r2["path"] == ["RAM"],
            "deleting the Variable does NOT help a running process: it keeps the OLD dates from RAM",
            "to make a running scheduler see a calendar fix, deleting the Variable is not enough")


def new_process_gets_new(**context):
    tt = _plugin(); key = tt._metadata_key(); _reset_ram(key)   # new pod = restarted scheduler: RAM empty
    _write(key, NEW)
    r1 = _call(tt)
    _report(context, "new_process_gets_new", [("1 new process (restart) asks", r1)],
            r1["which"] == "NEW (B)" and "VARIABLE" in r1["path"],
            "a restarted process has empty RAM, reads the Variable and gets the NEW dates",
            "restarting the scheduler (after refreshing or deleting the Variable) picks up the fix")


def after_ram_expiry_gets_new(**context):
    tt = _plugin(cache_ttl_seconds=60); key = tt._metadata_key(); _reset_ram(key)
    _write(key, OLD)
    r1 = _call(tt)
    wait = 65
    log.info(f"[CACHE-REFRESH] waiting {wait} s for the RAM entry (60 s) to expire ...")
    time.sleep(wait)
    _write(key, NEW)                                     # meanwhile another process refreshed the Variable
    r2 = _call(tt)
    _report(context, "after_ram_expiry_gets_new",
            [("1 cache old dates A (TTL 60 s)", r1), ("2 waited, Variable refreshed with B", f"after {wait} s"),
             ("3 same process asks again", r2)],
            r1["which"] == "OLD (A)" and r2["which"] == "NEW (B)" and "VARIABLE" in r2["path"],
            "once its RAM entry expires, the running process reads the Variable and gets the NEW dates",
            "without a restart, the fix is seen only after the RAM entry expires (with the default TTL: up to 24 h)")


def summary(**context):
    ti = context["ti"]
    rows = [ti.xcom_pull(task_ids=t, key="result") or {"scenario": t, "status": "NO RESULT", "path": "",
                                                        "which": "-", "detail": "task did not report"}
            for t in TASKS]
    lines = [f"  {'SCENARIO':<28} {'PATH (last call)':<18} {'DATES RETURNED':<15} RESULT"]
    for r in rows:
        lines.append(f"  {r['scenario']:<28} {r['path'][:18]:<18} {r['which']:<15} {r['status']}")
    log.info("[CACHE-REFRESH] SUMMARY\n" + "\n".join(lines))
    key = CustomCalendarTimetable(run_calendar=CAL)._metadata_key()
    gone = _delete(key)
    bad = [r for r in rows if r["status"] != "PASS"]
    out = log.error if bad else log.warning
    out(BAR)
    out(f"██  >>> CACHE REFRESH RESULT <<<   PASS {len(rows) - len(bad)} of {len(rows)}")
    out("██  a running process keeps old dates from RAM; restart it (or wait for RAM expiry) to pick up a fix")
    out(f"██  dummy Variable {key}: {'deleted' if gone else 'left in place (delete it in Admin -> Variables)'}")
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
                            trigger_rule="all_success" if i == 0 else "all_done")
             for i, t in enumerate(TASKS)]
    final = PythonOperator(task_id="summary", python_callable=summary, trigger_rule="all_done")
    for a, b in zip(tasks, tasks[1:] + [final]):
        a >> b


if __name__ == "__main__":
    dag.test()
