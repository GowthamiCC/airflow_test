"""
CALENDAR BACK-OFF TEST  -  proves how the 60-minute back-off behaves for an empty calendar   (plugin NOT changed)

DAG name to search:  calendar_backoff_test      (Trigger to run)
  * scheduler not starting runs?  airflow dags test calendar_backoff_test   (from any Airflow pod)

Uses a REAL calendar that has NO dates in the DB (EMPTY_CALENDAR). The plugin is called many times, exactly as
the scheduler calls it on every loop, and the real DB calls are COUNTED from the plugin's own log line
"Invoking GET_RUN_DATES". The DB connection is not changed. The back-off note lives in the process memory
(_EMPTY_RESULT_BACKOFF); only this pod's copy is used.

  task                              what it proves
  backoff_blocks_repeat_calls       1st call goes to the DB (0 rows -> error -> back-off note). The next 30 calls
                                    make NO DB call: they are stopped by the note and return no run.
  backoff_retries_after_60_min      the note is aged to 61 minutes (simulates the hour passing) -> the next call
                                    goes to the DB again -> still empty -> a NEW 60-minute note.
  backoff_lost_on_restart           a NEW pod (= a restarted scheduler) has no note -> its first call goes
                                    straight to the DB again. This is why, while the plugin's error crashes the
                                    scheduler, every restart hits the DB again (crash loop).
  backoff_ignores_fixed_cache       during the back-off a valid cache with future dates is put in the Variable
                                    (as if the calendar were fixed): the plugin STILL returns no run, because the
                                    back-off is checked before the Variable. Fixed data is only seen after the hour
                                    or a restart. (This is the only task that writes: a fake Variable for
                                    EMPTY_CALENDAR, deleted at the end.)
  summary                           one table with the DB-call counts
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
EMPTY_CALENDAR = ""     # a REAL calendar with NO dates in the DB, e.g. "mdd_2nd_bday_mth_cal"
REPEAT_CALLS = 30       # how many "scheduler loops" to simulate after the first call
# ==========================================================

DAG_ID = "calendar_backoff_test"
START_DATE = datetime(2026, 12, 1, tzinfo=timezone.utc)
log = logging.getLogger("airflow.task")
BAR = "█" * 100
TASKS = ["backoff_blocks_repeat_calls", "backoff_retries_after_60_min", "backoff_lost_on_restart",
         "backoff_ignores_fixed_cache"]
DB_MARK = "Invoking GET_RUN_DATES"
EMPTY_MARK = "returned no data"
BACKOFF_MARK = "Skipping GET_RUN_DATES"
VAR_MARK = "Cache refreshed from variable"


# ------------------------------------------------------------------ helpers
def _sdk_variable():
    from airflow.sdk import Variable as SdkVariable
    return SdkVariable


def _use_task_safe_airflow_access(module):
    """Inside a task Airflow 3 blocks airflow.models.Variable.set/delete ("Session must be set before!").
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


def _plugin():
    if not EMPTY_CALENDAR.strip():
        raise ValueError("Fill EMPTY_CALENDAR at the top of the file (a real calendar with no dates in the DB)")
    _use_task_safe_airflow_access(calendar_plugin)
    return CustomCalendarTimetable(run_calendar=EMPTY_CALENDAR.strip())


def _clear(key):
    """Start like a new pod: no RAM entry, no back-off note for this calendar."""
    with calendar_plugin._PROCESS_CACHE_LOCK:
        calendar_plugin._PROCESS_CACHE.pop(key, None)
    with calendar_plugin._EMPTY_RESULT_BACKOFF_LOCK:
        calendar_plugin._EMPTY_RESULT_BACKOFF.pop(key, None)


def _note(key):
    with calendar_plugin._EMPTY_RESULT_BACKOFF_LOCK:
        t = calendar_plugin._EMPTY_RESULT_BACKOFF.get(key)
    if t is None:
        return None, "no back-off note"
    until = t + calendar_plugin._EMPTY_RESULT_BACKOFF_SECONDS
    return t, (f"note set at {datetime.fromtimestamp(t, timezone.utc):%H:%M:%S} UTC, blocks the DB until "
               f"{datetime.fromtimestamp(until, timezone.utc):%H:%M:%S} UTC "
               f"({'active' if time.time() < until else 'expired'})")


class _Capture(logging.Handler):
    def __init__(self):
        super().__init__(logging.INFO)
        self.lines, self.thread = [], threading.get_ident()

    def emit(self, record):
        if record.thread == self.thread:
            self.lines.append(record.getMessage())


def _call(tt):
    """One scheduler loop: ask the plugin for the next run."""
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
    return {"ms": ms, "next": nxt, "err": err, "db": text.count(DB_MARK), "empty": EMPTY_MARK in text,
            "backoff": BACKOFF_MARK in text, "variable": VAR_MARK in text, "lines": cap.lines}


def _what(r):
    if r["db"]:
        return "DB call" + (" -> 0 rows -> error" if r["empty"] else "")
    if r["backoff"]:
        return "stopped by back-off (no DB call)"
    if r["variable"]:
        return "from Variable"
    return "from RAM" if r["next"] else "?"


def _report(context, scenario, status, expected, rows, db_calls, total_calls, detail):
    out = log.error if status == "FAIL" else log.warning
    out(BAR)
    out(f"██  BACK-OFF   {scenario:<30} {status}")
    out(f"██  expected : {expected}")
    for r in rows:
        out(f"██  {r}")
    out(f"██  DB calls : {db_calls} of {total_calls} plugin calls")
    out(f"██  detail   : {detail}")
    out(BAR)
    context["ti"].xcom_push(key="result", value={"scenario": scenario, "status": status, "db": db_calls,
                                                 "calls": total_calls, "detail": detail})
    if status == "FAIL":
        raise RuntimeError(f"{scenario}: {detail}")


# ------------------------------------------------------------------ scenarios
def backoff_blocks_repeat_calls(**context):
    tt = _plugin(); key = tt._metadata_key(); _clear(key)
    first = _call(tt)
    _, note = _note(key)
    rest = [_call(tt) for _ in range(int(REPEAT_CALLS))]
    db_rest = sum(r["db"] for r in rest)
    blocked = sum(1 for r in rest if r["backoff"] and not r["db"])
    no_run = sum(1 for r in rest if r["next"] is None)
    if not first["empty"]:
        return _report(context, "backoff_blocks_repeat_calls", "FAIL", "-", [f"call 1: {_what(first)}"],
                       first["db"], 1, f"{EMPTY_CALENDAR} returned dates - choose a calendar with no dates in the DB")
    ok = first["db"] == 1 and db_rest == 0 and blocked == len(rest)
    _report(context, "backoff_blocks_repeat_calls", "PASS" if ok else "FAIL",
            "1st call: DB -> 0 rows -> error -> back-off note; every later call: stopped by the note, no DB call",
            [f"call 1        : {_what(first)}   {first['ms']:.1f} ms   error raised: {'yes' if first['err'] else 'no'}",
             f"after call 1  : {note}",
             f"calls 2..{len(rest) + 1:<4}: {blocked} stopped by back-off, {db_rest} DB calls, "
             f"{no_run} returned no run, avg {sum(r['ms'] for r in rest) / max(len(rest), 1):.2f} ms"],
            first["db"] + db_rest, 1 + len(rest),
            f"without the back-off these {len(rest) + 1} calls would have made {len(rest) + 1} DB queries; "
            f"with it: {first['db'] + db_rest}")


def backoff_retries_after_60_min(**context):
    tt = _plugin(); key = tt._metadata_key(); _clear(key)
    first = _call(tt)
    t1, note1 = _note(key)
    blocked = _call(tt)
    with calendar_plugin._EMPTY_RESULT_BACKOFF_LOCK:     # simulate the hour passing: age the note to 61 min
        calendar_plugin._EMPTY_RESULT_BACKOFF[key] = time.time() - calendar_plugin._EMPTY_RESULT_BACKOFF_SECONDS - 60
    _, aged = _note(key)
    retry = _call(tt)
    t2, note2 = _note(key)
    ok = first["db"] == 1 and blocked["db"] == 0 and retry["db"] == 1 and t2 is not None and t2 > (t1 or 0)
    _report(context, "backoff_retries_after_60_min", "PASS" if ok else "FAIL",
            "within the hour: no DB call; after the hour: the next call asks the DB again, gets 0 rows and "
            "starts a NEW 60-minute note - so an empty calendar is checked about once an hour",
            [f"call 1        : {_what(first)}", f"              : {note1}",
             f"call 2        : {_what(blocked)}",
             f"(simulated)   : note aged to 61 min -> {aged}",
             f"call 3        : {_what(retry)}", f"              : {note2}"],
            first["db"] + blocked["db"] + retry["db"], 3,
            "the plugin has no timer: the retry happens only because the scheduler keeps asking")


def backoff_lost_on_restart(**context):
    tt = _plugin(); key = tt._metadata_key()
    _clear(key)                       # new pod = restarted scheduler: no back-off note in memory
    _, before = _note(key)
    first = _call(tt)
    second = _call(tt)
    ok = first["db"] == 1 and second["db"] == 0
    _report(context, "backoff_lost_on_restart", "PASS" if ok else "FAIL",
            "a new process has no back-off note, so its first call goes straight to the DB again "
            "(the note from the previous task's pod is gone)",
            [f"start (new pod): {before}", f"call 1        : {_what(first)}", f"call 2        : {_what(second)}"],
            first["db"] + second["db"], 2,
            "each scheduler restart forgets the back-off. While the plugin's 'No active data' error crashes the "
            "scheduler, every restart asks the DB again and crashes again - the crash loop")


def backoff_ignores_fixed_cache(**context):
    tt = _plugin(); key = tt._metadata_key(); _clear(key)
    first = _call(tt)                                     # 0 rows -> back-off note
    fixed = [date.today() + timedelta(days=d) for d in (2, 9)]
    try:
        _sdk_variable().set(key, json.dumps({"version": calendar_plugin._CACHE_FORMAT_VERSION,
                                             "fetched_at": time.time(),
                                             "dates": [d.isoformat() for d in fixed]}))   # "calendar fixed"
        during = _call(tt)
        with calendar_plugin._EMPTY_RESULT_BACKOFF_LOCK:  # the hour has passed
            calendar_plugin._EMPTY_RESULT_BACKOFF.pop(key, None)
        after = _call(tt)
        ok = during["next"] is None and during["backoff"] and after["next"] is not None and after["variable"]
        _report(context, "backoff_ignores_fixed_cache", "PASS" if ok else "FAIL",
                "while the note is active, even a valid cache with future dates is NOT used (back-off is checked "
                "before the Variable); once the note is gone, the fixed dates are used",
                [f"call 1          : {_what(first)}",
                 f"(setup)         : valid Variable with future dates written ({fixed[0]}, {fixed[1]})",
                 f"call 2 (note on): {_what(during)}   next run: {during['next'] or 'NONE'}",
                 f"(simulated)     : note removed (hour passed or restart)",
                 f"call 3          : {_what(after)}   next run: {after['next'] or 'NONE'}"],
                first["db"] + during["db"] + after["db"], 3,
                "a calendar fixed during the back-off is only picked up after the hour, or after a restart")
    finally:
        _clear(key)
        try:
            if hasattr(_sdk_variable(), "delete"):
                _sdk_variable().delete(key)
        except Exception:
            log.info(f"[BACKOFF-TEST] delete {key} in Admin -> Variables")


def summary(**context):
    ti = context["ti"]
    rows = [ti.xcom_pull(task_ids=t, key="result") or {"scenario": t, "status": "NO RESULT", "db": "-", "calls": "-",
                                                        "detail": "task did not report"} for t in TASKS]
    lines = [f"  {'SCENARIO':<30} {'DB CALLS':>9} {'OF CALLS':>9}  RESULT"]
    for r in rows:
        lines.append(f"  {r['scenario']:<30} {str(r['db']):>9} {str(r['calls']):>9}  {r['status']}")
    log.info("[BACKOFF-TEST] SUMMARY\n" + "\n".join(lines))
    bad = [r for r in rows if r["status"] != "PASS"]
    out = log.error if bad else log.warning
    out(BAR)
    out(f"██  >>> BACK-OFF RESULT <<<   PASS {len(rows) - len(bad)} of {len(rows)}")
    out(BAR)


with DAG(
    dag_id=DAG_ID,
    schedule=None,                    # Trigger to run
    start_date=START_DATE,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["calendar-test", "backoff"],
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
