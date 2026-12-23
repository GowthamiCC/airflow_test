"""
CALENDAR CACHE TEST  -  does CustomCalendarTimetable really go to the DB when there is no cache?

DAG name to search:  calendar_cache_test
  * runs once automatically after deploy
  * click "Trigger" to run it again any time
  * results: task "cache_test" -> Logs

For every calendar combination in CALENDARS below it does 4 steps, one after another:

  STEP 1  DB DIRECT   runs SELECT * FROM CALENDAR.GET_RUN_DATES(run, exclude) itself
                      -> how many dates the DB has, and how long the raw DB call takes
  STEP 2  NO CACHE    calls your plugin with the cache switched off FOR THIS DAG ONLY
                      (its own RAM cache is cleared and it is told not to read the Variable)
                      -> it MUST go to the DB
  STEP 3  VARIABLE    clears only the RAM cache, calls your plugin again
                      -> it MUST read the Airflow Variable saved in step 2 (no DB call)
  STEP 4  RAM         calls your plugin again without clearing anything
                      -> it MUST use the RAM cache (no DB, no Variable)

How it proves where the dates came from (your plugin's own log lines):
  "Invoking GET_RUN_DATES"         -> went to the DB
  "Cache refreshed from variable"  -> read the Airflow Variable
  neither of them                  -> used the RAM cache
It also checks that step 2 saved fresh dates into the Variable, and that all steps
give the same next run.

Only this ONE DAG is affected. Nothing is deleted: the shared Variable cached_dates_for_...
stays in place for all your other DAGs, so none of them are pushed to the DB.
(Step 2 only refreshes that Variable with the dates it just fetched.)
"""
from datetime import datetime, timezone
import logging
import threading
import time

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

# ---- your calendar plugin: plugins/custom_calendar_timetable.py ----
import custom_calendar_timetable as calendar_plugin
from custom_calendar_timetable import CustomCalendarTimetable

# ====================== FILL IN YOUR CALENDARS HERE ======================
# One entry per line:
#   "run_calendar"                          -> run calendar only
#   ("run_calendar", "exclude_calendar")    -> run calendar + exclude calendar
CALENDARS = [
    # "run_calendar_1",
    # ("run_calendar_1", "exclude_calendar_1"),
]
# =========================================================================

DAG_ID = "calendar_cache_test"
START_DATE = datetime(2026, 12, 1, tzinfo=timezone.utc)
log = logging.getLogger("airflow.task")
BAR = "█" * 100

DB_MARK = "Invoking GET_RUN_DATES"
VAR_MARK = "Cache refreshed from variable"
EMPTY_MARK = "returned no data"
LOCK_MARK = "already in progress"
BACKOFF_MARK = "Skipping GET_RUN_DATES"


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
        raise ValueError("CALENDARS is empty - add at least one entry at the top of the file")
    return out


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


def _variable_value(key):
    try:
        return _sdk_variable().get(key, default=None)
    except Exception:
        return None


def _clear_ram(key, backoff_too=False):
    with calendar_plugin._PROCESS_CACHE_LOCK:
        calendar_plugin._PROCESS_CACHE.pop(key, None)
    if backoff_too:
        with calendar_plugin._EMPTY_RESULT_BACKOFF_LOCK:
            calendar_plugin._EMPTY_RESULT_BACKOFF.pop(key, None)


class _Capture(logging.Handler):
    """Collect the plugin's own log lines written by THIS thread during one call."""
    def __init__(self):
        super().__init__(logging.INFO)
        self.lines, self.thread = [], threading.get_ident()

    def emit(self, record):
        if record.thread == self.thread:
            self.lines.append(record.getMessage())


def _call_plugin(tt):
    """Ask the plugin for the next run, like the scheduler does. Returns dict with timing and proof."""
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
    if DB_MARK in text:
        source = "DB"
    elif VAR_MARK in text:
        source = "VARIABLE"
    elif BACKOFF_MARK in text:
        source = "BACKOFF (skipped DB)"
    elif LOCK_MARK in text:
        source = "LOCK BUSY"
    elif err is None and nxt is not None:
        source = "RAM"
    else:
        source = "UNKNOWN"
    return {"ms": ms, "next": nxt, "err": err, "source": source,
            "empty": EMPTY_MARK in text, "lines": cap.lines}


def _db_direct(tt):
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    t0 = time.perf_counter()
    try:
        rows = PostgresHook(postgres_conn_id=tt.postgres_conn_id).get_records(
            "SELECT * FROM CALENDAR.GET_RUN_DATES(%s::varchar, %s::varchar)",
            (tt.run_calendar, tt.exclude_calendar))
        return {"ms": (time.perf_counter() - t0) * 1000, "rows": len(rows), "err": None}
    except Exception as exc:
        return {"ms": (time.perf_counter() - t0) * 1000, "rows": None, "err": f"{type(exc).__name__}: {exc}"}


def _fmt_ms(step):
    if step.get("source") == "SKIPPED":
        return "skipped"
    return "FAILED" if step.get("err") else f"{step['ms']:.0f} ms"


# ------------------------------------------------------------------ the test
def cache_test(**context):
    entries = _entries()
    _use_task_safe_airflow_access(calendar_plugin)
    results = []

    for run_cal, excl_cal in entries:
        tt = CustomCalendarTimetable(run_calendar=run_cal, exclude_calendar=excl_cal)
        key = tt._metadata_key()
        r = {"run": run_cal, "excl": excl_cal or "-", "key": key, "notes": []}

        # STEP 1  raw DB call
        r["direct"] = _db_direct(tt)

        # STEP 2  cache off for THIS DAG only -> must go to the DB
        _clear_ram(key, backoff_too=True)              # this pod's own RAM only
        r["var_before"] = _variable_value(key)
        tt._read_metadata_cache = lambda: None          # this object ignores the Variable
        r["s2"] = _call_plugin(tt)
        del tt._read_metadata_cache
        r["var_after"] = _variable_value(key)
        r["var_refreshed"] = r["var_after"] is not None and r["var_after"] != r["var_before"]

        skipped = {"ms": 0, "next": None, "err": None, "source": "SKIPPED", "empty": False, "lines": []}
        if r["direct"]["rows"] == 0 or r["s2"]["err"]:
            # nothing was cached, so steps 3 and 4 have nothing to test
            r["s3"], r["s4"] = dict(skipped), dict(skipped)
        else:
            # STEP 3  RAM cleared -> must read the Variable
            _clear_ram(key)
            r["s3"] = _call_plugin(tt)

            # STEP 4  nothing cleared -> must use RAM
            r["s4"] = _call_plugin(tt)

        # verdict
        rows = r["direct"]["rows"]
        checks = []
        if r["direct"]["err"]:
            verdict = "DB ERROR"
            checks.append(f"direct DB call failed: {r['direct']['err']}")
        elif rows == 0:
            ok = r["s2"]["source"] == "DB" and r["s2"]["err"]
            verdict = "NO DATA IN DB" if ok else "FAIL"
            checks.append("DB has 0 dates -> plugin went to DB and raised the error"
                          if ok else "DB has 0 dates but the plugin did not behave as expected")
        else:
            if r["s2"]["source"] != "DB":
                checks.append(f"step 2 expected DB, got {r['s2']['source']}")
            if not r["var_refreshed"]:
                checks.append("Variable was not refreshed after the DB fetch")
            if r["s3"]["source"] != "VARIABLE":
                checks.append(f"step 3 expected VARIABLE, got {r['s3']['source']}")
            if r["s4"]["source"] != "RAM":
                checks.append(f"step 4 expected RAM, got {r['s4']['source']}")
            nexts = {r["s2"]["next"], r["s3"]["next"], r["s4"]["next"]}
            if len(nexts) != 1 or None in nexts:
                checks.append(f"next run differs between steps: {sorted(map(str, nexts))}")
            for s in ("s2", "s3", "s4"):
                if r[s]["err"]:
                    checks.append(f"{s}: {r[s]['err']}")
            verdict = "PASS" if not checks else "FAIL"
        r["verdict"], r["checks"] = verdict, checks
        results.append(r)

        # per-combination block
        good = verdict in ("PASS", "NO DATA IN DB")
        out = log.warning if good else log.error
        out(BAR)
        out(f"██  {verdict:<14} run_calendar={run_cal}   exclude_calendar={excl_cal or '-'}")
        out(f"██  plugin called as   : CustomCalendarTimetable(run_calendar={run_cal!r}, exclude_calendar={excl_cal!r})")
        out(f"██  STEP 1 DB DIRECT   : {_fmt_ms(r['direct']):>9}   dates in DB: {rows if rows is not None else '?'}")
        out(f"██  STEP 2 NO CACHE    : {_fmt_ms(r['s2']):>9}   source: {r['s2']['source']:<10} "
            f"next run: {r['s2']['next'] or r['s2']['err']}")
        out(f"██  STEP 3 VARIABLE    : {_fmt_ms(r['s3']):>9}   source: {r['s3']['source']:<10} "
            f"next run: {r['s3']['next'] or r['s3']['err']}")
        out(f"██  STEP 4 RAM         : {_fmt_ms(r['s4']):>9}   source: {r['s4']['source']:<10} "
            f"next run: {r['s4']['next'] or r['s4']['err']}")
        out(f"██  Variable {key}: existed before={'yes' if r['var_before'] else 'no'}  "
            f"refreshed by step 2={'yes' if r['var_refreshed'] else 'no'}  (never deleted)")
        for c in checks + r["notes"]:
            out(f"██    -> {c}")
        out(BAR)
        log.info("[CACHE-TEST] plugin log lines in step 2 (DB fetch):\n  " + "\n  ".join(r["s2"]["lines"] or ["(none)"]))

    # ---------------- summary
    w = max(12, max(len(r["run"]) for r in results))
    we = max(16, max(len(r["excl"]) for r in results))
    lines = [f"  {'RUN CALENDAR':<{w}} {'EXCLUDE CALENDAR':<{we}} {'DB DIRECT':>9} {'DATES':>6} "
             f"{'NO CACHE':>9} {'VARIABLE':>9} {'RAM':>9}  RESULT"]
    for r in results:
        lines.append(f"  {r['run']:<{w}} {r['excl']:<{we}} {_fmt_ms(r['direct']):>9} "
                     f"{str(r['direct']['rows'] if r['direct']['rows'] is not None else '?'):>6} "
                     f"{_fmt_ms(r['s2']) + ('' if r['s2']['source'] == 'DB' else '*'):>9} "
                     f"{_fmt_ms(r['s3']) + ('' if r['s3']['source'] in ('VARIABLE', 'SKIPPED') else '*'):>9} "
                     f"{_fmt_ms(r['s4']) + ('' if r['s4']['source'] in ('RAM', 'SKIPPED') else '*'):>9}  {r['verdict']}")
    lines.append("  * = that step did NOT use the expected source (see the block for that calendar above)")
    log.info("[CACHE-TEST] SUMMARY\n" + "\n".join(lines))

    fails = [r for r in results if r["verdict"] not in ("PASS", "NO DATA IN DB")]
    nodata = [r for r in results if r["verdict"] == "NO DATA IN DB"]
    passed = [r for r in results if r["verdict"] == "PASS"]

    def avg(step):
        v = [r[step]["ms"] for r in passed if not r[step].get("err")]
        return f"{sum(v) / len(v):.0f} ms" if v else "-"

    out = log.error if fails else log.warning
    out(BAR)
    out(f"██  >>> CALENDAR CACHE TEST RESULT <<<   {len(results)} calendar combinations")
    out(f"██  PASS {len(passed)}   NO DATA IN DB {len(nodata)}   FAIL {len(fails)}")
    out(f"██  avg time (PASS only):  DB direct {avg('direct')}   no cache {avg('s2')}   "
        f"variable {avg('s3')}   RAM {avg('s4')}")
    for r in nodata:
        out(f"██  NO DATA   run={r['run']} exclude={r['excl']}  -> GET_RUN_DATES returns 0 rows (fix the calendar data)")
    for r in fails:
        out(f"██  FAIL      run={r['run']} exclude={r['excl']}  -> {'; '.join(r['checks'])}")
    out(BAR)
    return {"pass": len(passed), "no_data": len(nodata), "fail": len(fails)}


with DAG(
    dag_id=DAG_ID,
    schedule="@once",                 # runs once on deploy; click Trigger to run again
    start_date=START_DATE,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["calendar-test", "cache-test"],
    doc_md=__doc__,
    default_args={"retries": 0},
) as dag:
    PythonOperator(task_id="cache_test", python_callable=cache_test)
