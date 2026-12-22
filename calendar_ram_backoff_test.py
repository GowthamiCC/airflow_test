"""
CALENDAR RAM-CACHE / BACK-OFF TEST  -  one DAG, plugin code NOT changed

DAG name to search:  calendar_ram_backoff_test
  * runs once automatically after deploy, click "Trigger" to run it again
  * results: task "ram_backoff_test" -> Logs

Your plugin keeps two things in the memory of the running process:
  _PROCESS_CACHE         RAM cache of dates      { key: (expires_at, record) }
  _EMPTY_RESULT_BACKOFF  60-minute back-off      { key: time of last empty DB result }
This DAG changes ONLY its own pod's copy of them (other DAGs/pods have their own copy and are
not touched) to push the plugin down each path, then checks the plugin's own log lines.

Order inside the plugin on every call:
  RAM cache -> back-off check -> Airflow Variable -> advisory lock -> DB

  S1  RAM HIT            call twice                                   -> 2nd call from RAM
  S2  RAM EXPIRED        set the RAM entry's expiry in the past        -> passes back-off check,
                                                                          reads the Variable
  S3  RAM + VARIABLE     RAM expired, and the plugin is built with     -> reads Variable, sees it
      EXPIRED            cache_ttl_seconds=1 (a normal plugin argument) is too old, goes to DB
  S4  REAL BACK-OFF      EMPTY_CALENDAR (0 rows in DB): call twice     -> 1st: DB, 0 rows, error
                                                                          2nd: back-off, NO DB call
  S5  BACK-OFF ON GOOD   put a fresh back-off entry on GOOD_CALENDAR   -> back-off, no DB call,
      CALENDAR                                                            NO next run (even though
                                                                          the DB has dates)
  S6  BACK-OFF EXPIRED   back-off entry 61 minutes old                 -> passes back-off check,
                                                                          reads the Variable

Plugin log lines used as proof:
  "Invoking GET_RUN_DATES"          went to the DB
  "Cache refreshed from variable"   read the Airflow Variable (written BEFORE the age check)
  "Skipping GET_RUN_DATES"          stopped by the 60-minute back-off
  none of them                      answered from RAM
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
# A calendar that HAS dates in the DB. Exclude calendar optional (None = run calendar only).
GOOD_RUN_CALENDAR = ""            # e.g. "prf_nyse_business_next_day"
GOOD_EXCLUDE_CALENDAR = None      # e.g. "nyse_holidays"  or None

# A calendar that returns 0 rows from GET_RUN_DATES (for the real back-off test S4).
# Leave "" to skip S4.
EMPTY_CALENDAR = ""               # e.g. "mdd_2nd_bday_mth_cal"
# ==========================================================

DAG_ID = "calendar_ram_backoff_test"
START_DATE = datetime(2026, 12, 1, tzinfo=timezone.utc)
log = logging.getLogger("airflow.task")
BAR = "█" * 100

DB_MARK = "Invoking GET_RUN_DATES"
VAR_MARK = "Cache refreshed from variable"
BACKOFF_MARK = "Skipping GET_RUN_DATES"
LOCK_MARK = "already in progress"
EMPTY_MARK = "returned no data"


# ------------------------------------------------------------------ helpers
def _use_task_safe_airflow_access(module):
    """Inside a task Airflow 3 blocks airflow.models.Variable.set ("Session must be set before!").
    For THIS test process only, point the plugin module at the task-safe airflow.sdk versions."""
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


class _Capture(logging.Handler):
    def __init__(self):
        super().__init__(logging.INFO)
        self.lines, self.thread = [], threading.get_ident()

    def emit(self, record):
        if record.thread == self.thread:
            self.lines.append(record.getMessage())


def _call(tt):
    """Ask the plugin for the next run (like the scheduler). Returns timing, result and which paths it took."""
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
    path = []
    if BACKOFF_MARK in text:
        path.append("BACKOFF")
    if VAR_MARK in text:
        path.append("VARIABLE")
    if LOCK_MARK in text:
        path.append("LOCK-BUSY")
    if DB_MARK in text:
        path.append("DB")
    if EMPTY_MARK in text:
        path.append("0-ROWS")
    if not path and err is None and nxt is not None:
        path.append("RAM")
    return {"ms": ms, "next": nxt, "err": err, "path": path or ["?"], "lines": cap.lines}


def _key(tt):
    return tt._metadata_key()


def _ram_clear(key):
    with calendar_plugin._PROCESS_CACHE_LOCK:
        calendar_plugin._PROCESS_CACHE.pop(key, None)


def _ram_expire(key):
    """Keep the RAM entry but move its expiry into the past."""
    with calendar_plugin._PROCESS_CACHE_LOCK:
        entry = calendar_plugin._PROCESS_CACHE.get(key)
        if entry is None:
            return False
        calendar_plugin._PROCESS_CACHE[key] = (time.time() - 1, entry[1])
        return True


def _backoff_set(key, seconds_ago):
    with calendar_plugin._EMPTY_RESULT_BACKOFF_LOCK:
        calendar_plugin._EMPTY_RESULT_BACKOFF[key] = time.time() - seconds_ago


def _backoff_clear(key):
    with calendar_plugin._EMPTY_RESULT_BACKOFF_LOCK:
        calendar_plugin._EMPTY_RESULT_BACKOFF.pop(key, None)


def _backoff_seconds():
    return int(getattr(calendar_plugin, "_EMPTY_RESULT_BACKOFF_SECONDS", 3600))


# ------------------------------------------------------------------ the test
def ram_backoff_test(**context):
    if not GOOD_RUN_CALENDAR.strip():
        raise ValueError("Fill GOOD_RUN_CALENDAR at the top of the file (a calendar that has dates in the DB)")
    _use_task_safe_airflow_access(calendar_plugin)
    good_args = dict(run_calendar=GOOD_RUN_CALENDAR.strip(),
                     exclude_calendar=(GOOD_EXCLUDE_CALENDAR or "").strip() or None)
    good = CustomCalendarTimetable(**good_args)
    gkey = _key(good)
    rows = []

    def record(sid, title, did, expected, res, ok, note=""):
        rows.append(dict(sid=sid, title=title, did=did, expected=expected, res=res, ok=ok, note=note))
        out = log.warning if ok else log.error
        out(BAR)
        out(f"██  {sid} {title:<28} {'PASS' if ok else 'FAIL'}")
        out(f"██     did      : {did}")
        out(f"██     expected : {expected}")
        out(f"██     got      : path {' -> '.join(res['path'])}   {res['ms']:.0f} ms   "
            f"next run: {res['next'] or res['err'] or 'NONE'}")
        if note:
            out(f"██     note     : {note}")
        out(BAR)
        log.info(f"[RAM-BACKOFF-TEST] {sid} plugin log lines:\n  " + "\n  ".join(res["lines"] or ["(none - RAM)"]))

    log.warning(BAR)
    log.warning(f"██  GOOD calendar : CustomCalendarTimetable(run_calendar={good_args['run_calendar']!r}, "
                f"exclude_calendar={good_args['exclude_calendar']!r})")
    log.warning(f"██  EMPTY calendar: {EMPTY_CALENDAR or '(not set - S4 skipped)'}")
    log.warning(f"██  only this pod's RAM cache / back-off are changed; plugin code is not changed")
    log.warning(BAR)

    _backoff_clear(gkey)

    # S1 RAM HIT -------------------------------------------------------------
    _ram_clear(gkey)
    warm = _call(good)                       # fills RAM (from Variable or DB)
    res = _call(good)
    record("S1", "RAM HIT", "called the plugin twice (1st call filled RAM via " + "->".join(warm["path"]) + ")",
           "2nd call answered from RAM: no Variable read, no DB call",
           res, res["path"] == ["RAM"] and res["next"] is not None)

    # S2 RAM EXPIRED ----------------------------------------------------------
    expired = _ram_expire(gkey)
    res = _call(good)
    record("S2", "RAM EXPIRED", "moved the RAM entry's expiry into the past" + ("" if expired else " (no entry!)"),
           "passes the back-off check (none), reads the fresh Variable, no DB call",
           res, res["path"] == ["VARIABLE"] and res["next"] is not None)
    first_next = res["next"]

    # S3 RAM + VARIABLE EXPIRED ----------------------------------------------
    short = CustomCalendarTimetable(**good_args, cache_ttl_seconds=1)   # normal plugin argument
    time.sleep(2)                                                       # Variable now older than 1 s
    _ram_expire(gkey) or _ram_clear(gkey)
    res = _call(short)
    ok = "VARIABLE" in res["path"] and "DB" in res["path"] and res["next"] is not None
    record("S3", "RAM + VARIABLE EXPIRED",
           "RAM expired + plugin built with cache_ttl_seconds=1 (only this call), waited 2 s",
           "reads the Variable, sees it is too old, takes the lock, goes to DB, saves fresh dates",
           res, ok, "if path shows LOCK-BUSY instead of DB, another process was refreshing - it then "
                    "returns the old dates" if not ok else "")
    _ram_clear(gkey)                         # drop the 1-second-TTL entry from RAM

    # S4 REAL BACK-OFF --------------------------------------------------------
    if EMPTY_CALENDAR.strip():
        empty = CustomCalendarTimetable(run_calendar=EMPTY_CALENDAR.strip())
        ekey = _key(empty)
        _ram_clear(ekey)
        _backoff_clear(ekey)
        first = _call(empty)
        res = _call(empty)
        ok = ("DB" in first["path"] and first["err"] is not None
              and "BACKOFF" in res["path"] and "DB" not in res["path"] and res["next"] is None)
        record("S4", "REAL BACK-OFF",
               f"called {EMPTY_CALENDAR} twice (1st call: path {'->'.join(first['path'])}, "
               f"{first['err'] or first['next']})",
               "2nd call stopped by the 60-minute back-off: no DB call, no next run",
               res, ok, "" if "0-ROWS" in first["path"] else
               "1st call did not get 0 rows - is EMPTY_CALENDAR really empty in the DB?")
        _backoff_clear(ekey)                 # leave this pod clean

    # S5 BACK-OFF ON GOOD CALENDAR -------------------------------------------
    _ram_clear(gkey)
    _backoff_set(gkey, seconds_ago=0)
    res = _call(good)
    record("S5", "BACK-OFF ON GOOD CALENDAR",
           "added a fresh back-off entry for the GOOD calendar, RAM cleared",
           "stopped by back-off: no Variable read, no DB call, returns NO next run",
           res, res["path"] == ["BACKOFF"] and res["next"] is None,
           "while a back-off is active the scheduler gets NO next run, even though the Variable and DB "
           "have dates")

    # S6 BACK-OFF EXPIRED -----------------------------------------------------
    _ram_clear(gkey)
    _backoff_set(gkey, seconds_ago=_backoff_seconds() + 60)
    res = _call(good)
    record("S6", "BACK-OFF EXPIRED",
           f"back-off entry set to {(_backoff_seconds() + 60) // 60} minutes ago, RAM cleared",
           "passes the back-off check, reads the Variable, next run returned",
           res, "BACKOFF" not in res["path"] and "VARIABLE" in res["path"] and res["next"] is not None)
    _backoff_clear(gkey)

    # summary -----------------------------------------------------------------
    w = max(len(r["title"]) for r in rows)
    lines = [f"  {'':<3} {'SCENARIO':<{w}} {'PATH TAKEN':<28} {'TIME':>8}  {'NEXT RUN':<27} RESULT"]
    for r in rows:
        lines.append(f"  {r['sid']:<3} {r['title']:<{w}} {' -> '.join(r['res']['path']):<28} "
                     f"{r['res']['ms']:>6.0f} ms  {str(r['res']['next'] or 'NONE'):<27} "
                     f"{'PASS' if r['ok'] else 'FAIL'}")
    log.info("[RAM-BACKOFF-TEST] SUMMARY\n" + "\n".join(lines))

    fails = [r for r in rows if not r["ok"]]
    out = log.error if fails else log.warning
    out(BAR)
    out(f"██  >>> RAM CACHE / BACK-OFF TEST RESULT <<<   PASS {len(rows) - len(fails)} of {len(rows)}")
    for r in fails:
        out(f"██  FAIL {r['sid']} {r['title']}: expected {r['expected']}; got {' -> '.join(r['res']['path'])}")
    out(BAR)
    return {"pass": len(rows) - len(fails), "total": len(rows)}


with DAG(
    dag_id=DAG_ID,
    schedule="@once",                 # runs once on deploy; click Trigger to run again
    start_date=START_DATE,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["calendar-test", "ram-backoff-test"],
    doc_md=__doc__,
    default_args={"retries": 0},
) as dag:
    PythonOperator(task_id="ram_backoff_test", python_callable=ram_backoff_test)
