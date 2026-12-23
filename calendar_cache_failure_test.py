"""
CALENDAR CACHE FAILURE TEST  -  one DAG, plugin code NOT changed

DAG name to search:  calendar_cache_failure_test
  * runs once automatically after deploy, click "Trigger" to run it again
  * results: task "cache_failure_test" -> Logs

Covers these cases of the caching test strategy:

  C2  STAMPEDE           10 callers ask at the same moment with an expired cache
                         -> expected: only ONE of them calls the DB
  D1  LOCK BUSY + CACHE  this DAG holds the plugin's advisory lock from a 2nd DB connection
                         (as if another scheduler were refreshing), cache expired
                         -> expected: old dates returned, no DB call
  D2  LOCK BUSY, NO      lock held, and this call ignores the Variable
      CACHE              -> code predicts: NO next run (known risk)
  D3  DB UNREACHABLE     plugin built with postgres_conn_id = BAD_CONN_ID, cache expired
      + CACHE            -> expected: old dates returned, error logged
  D4  0 ROWS OVER A      dummy calendar (not in the DB) with a valid but expired cache
      GOOD CACHE         -> code predicts: good cache DELETED, error raised (known risk)
  E1  BAD JSON           dummy cache Variable holds junk        -> ignored, goes to DB
  E2  WRONG VERSION      dummy cache with "version": 1           -> ignored, goes to DB
  E3  FUTURE fetched_at  dummy cache dated tomorrow              -> ignored, goes to DB
  E4  VALID HAND-WRITTEN dummy cache with made-up dates          -> those dates used, no DB call
  E5  KEY COLLISION      cache for run "<dummy>_a_b" read by run "<dummy>_a" + exclude "b"
                         -> code predicts: same key, gets the other calendar's dates (known risk)

What this DAG changes, and what it never changes:
  * The GOOD calendar's shared Variable is only READ (C2, D1, D3) or refreshed with fresh DB
    dates by the plugin itself (C2). It is never deleted or overwritten with bad data.
  * Bad data is written ONLY to Variables of dummy calendar names (DUMMY_PREFIX ...), which must
    NOT exist in the calendar DB. They are deleted again at the end.
  * Only this pod's RAM cache / back-off are touched. Other DAGs and pods are not affected.

Results per case:
  PASS             the plugin did what it should
  FAIL             it did not (the line says what happened)
  RISK CONFIRMED   a known risk (D2, D4, E5) really happens in your environment
  RISK NOT SEEN    the predicted risky behaviour did not happen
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
# A calendar that HAS dates in the DB (exclude optional, None = run calendar only).
GOOD_RUN_CALENDAR = ""            # e.g. "prf_nyse_business_next_day"
GOOD_EXCLUDE_CALENDAR = None      # e.g. "nyse_holidays"  or None

# D3: a connection id the plugin cannot use.
#   Default: an id that does not exist.
#   For a real network failure, create a Postgres connection with a wrong host
#   (Admin -> Connections) and put its id here.
BAD_CONN_ID = "calendar_cache_test_no_such_conn"

# Start of the dummy calendar names used for bad-data tests. They must NOT exist in the DB.
DUMMY_PREFIX = "zz_cachetest"

# C2: how many callers ask at the same moment.
CONCURRENT_CALLERS = 10
# ==========================================================

DAG_ID = "calendar_cache_failure_test"
START_DATE = datetime(2026, 12, 1, tzinfo=timezone.utc)
log = logging.getLogger("airflow.task")
BAR = "█" * 100
SHORT_TTL = 5                     # seconds; the test's own cache_ttl_seconds for "expired" cases

DB_MARK = "Invoking GET_RUN_DATES"
VAR_MARK = "Cache refreshed from variable"
BACKOFF_MARK = "Skipping GET_RUN_DATES"
LOCK_MARK = "already in progress"
EMPTY_MARK = "returned no data"
INVALID_MARK = "Ignoring invalid metadata cache"
REFRESH_FAIL_MARK = "Unable to refresh calendar"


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


def _var_get(key):
    try:
        return _sdk_variable().get(key, default=None)
    except Exception:
        return None


def _var_set(key, value):
    _sdk_variable().set(key, value)


def _var_delete(key):
    SdkVariable = _sdk_variable()
    if hasattr(SdkVariable, "delete"):
        try:
            SdkVariable.delete(key)
            return True
        except Exception:
            return False
    return False


def _cache_json(dates, fetched_at, version=2):
    return json.dumps({"version": version, "fetched_at": fetched_at,
                       "dates": [d.isoformat() for d in dates]})


def _ram_clear(key):
    with calendar_plugin._PROCESS_CACHE_LOCK:
        calendar_plugin._PROCESS_CACHE.pop(key, None)


def _backoff_clear(key):
    with calendar_plugin._EMPTY_RESULT_BACKOFF_LOCK:
        calendar_plugin._EMPTY_RESULT_BACKOFF.pop(key, None)


def _reset(key):
    _ram_clear(key)
    _backoff_clear(key)


class _Capture(logging.Handler):
    """Collect the plugin's own log lines written by THIS thread during one call."""
    def __init__(self):
        super().__init__(logging.INFO)
        self.lines, self.thread = [], threading.get_ident()

    def emit(self, record):
        if record.thread == self.thread:
            self.lines.append(record.getMessage())


def _call(tt):
    """Ask the plugin for the next run, like the scheduler. Returns timing, result and the paths it took."""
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
    path = [name for mark, name in ((BACKOFF_MARK, "BACKOFF"), (INVALID_MARK, "INVALID-CACHE"),
                                    (VAR_MARK, "VARIABLE"), (LOCK_MARK, "LOCK-BUSY"), (DB_MARK, "DB"),
                                    (EMPTY_MARK, "0-ROWS"), (REFRESH_FAIL_MARK, "REFRESH-FAILED"))
            if mark in text]
    if not path and err is None and nxt is not None:
        path = ["RAM"]
    return {"ms": ms, "next": nxt, "err": err, "path": path or ["?"], "lines": cap.lines}


class _HoldLock:
    """Hold the plugin's advisory lock from a separate DB connection (like another scheduler refreshing)."""
    def __init__(self, tt):
        self.tt, self.conn = tt, None

    def __enter__(self):
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        self.conn = PostgresHook(postgres_conn_id=self.tt.postgres_conn_id).get_conn()
        self.conn.autocommit = True
        cur = self.conn.cursor()
        cur.execute("SELECT pg_advisory_lock(%s)", (self.tt._lock_id(),))
        return self

    def __exit__(self, *exc):
        try:
            cur = self.conn.cursor()
            cur.execute("SELECT pg_advisory_unlock(%s)", (self.tt._lock_id(),))
        finally:
            self.conn.close()


def _date_of(nxt, tt):
    if nxt is None:
        return None
    try:
        import pendulum
        return pendulum.instance(nxt).in_timezone(tt._tz).date()
    except Exception:
        return nxt.date()


# ------------------------------------------------------------------ the test
def cache_failure_test(**context):
    if not GOOD_RUN_CALENDAR.strip():
        raise ValueError("Fill GOOD_RUN_CALENDAR at the top of the file (a calendar that has dates in the DB)")
    _use_task_safe_airflow_access(calendar_plugin)
    good_args = dict(run_calendar=GOOD_RUN_CALENDAR.strip(),
                     exclude_calendar=(GOOD_EXCLUDE_CALENDAR or "").strip() or None)
    good = CustomCalendarTimetable(**good_args)
    gkey = good._metadata_key()
    rows = []
    dummy_keys = set()

    def record(cid, title, did, expected, res, status, detail=""):
        rows.append(dict(cid=cid, title=title, res=res, status=status, detail=detail))
        out = log.error if status == "FAIL" else log.warning
        out(BAR)
        out(f"██  {cid} {title:<30} {status}")
        out(f"██     did      : {did}")
        out(f"██     expected : {expected}")
        out(f"██     got      : path {' -> '.join(res['path'])}   {res['ms']:.0f} ms   "
            f"next run: {res['next'] or res['err'] or 'NONE'}")
        if detail:
            out(f"██     detail   : {detail}")
        out(BAR)
        log.info(f"[CACHE-FAILURE-TEST] {cid} plugin log lines:\n  " + "\n  ".join(res["lines"] or ["(none - RAM)"]))

    def risk(confirmed):
        return "RISK CONFIRMED" if confirmed else "RISK NOT SEEN"

    def make_stale():
        """Make sure the GOOD calendar's Variable exists, then wait until it is older than SHORT_TTL."""
        _reset(gkey)
        warm = _call(good)
        if warm["next"] is None:
            raise RuntimeError(f"GOOD calendar {good_args} gave no next run "
                               f"({warm['err'] or 'NONE'}) - pick a calendar that has future dates")
        time.sleep(SHORT_TTL + 1)
        _reset(gkey)

    log.warning(BAR)
    log.warning(f"██  GOOD calendar : CustomCalendarTimetable(run_calendar={good_args['run_calendar']!r}, "
                f"exclude_calendar={good_args['exclude_calendar']!r})   key {gkey}")
    log.warning(f"██  dummy names   : {DUMMY_PREFIX}_...   (must NOT exist in the calendar DB)")
    log.warning(f"██  bad conn id   : {BAD_CONN_ID}")
    log.warning(BAR)

    try:
        # C2 STAMPEDE ----------------------------------------------------------
        make_stale()
        n = max(2, int(CONCURRENT_CALLERS))
        results = [None] * n
        barrier = threading.Barrier(n)

        def caller(i):
            tt = CustomCalendarTimetable(**good_args, cache_ttl_seconds=SHORT_TTL)
            barrier.wait()
            results[i] = _call(tt)

        threads = [threading.Thread(target=caller, args=(i,)) for i in range(n)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        db_calls = sum(1 for r in results if "DB" in r["path"])
        no_run = sum(1 for r in results if r["next"] is None)
        summary_res = {"ms": max(r["ms"] for r in results), "next": results[0]["next"], "err": None,
                       "path": [f"{db_calls} DB", f"{sum(1 for r in results if 'LOCK-BUSY' in r['path'])} LOCK-BUSY",
                                f"{sum(1 for r in results if r['path'] == ['RAM'])} RAM",
                                f"{sum(1 for r in results if r['path'] == ['VARIABLE'])} VARIABLE"],
                       "lines": [f"caller {i}: {' -> '.join(r['path'])}  {r['ms']:.0f} ms  next {r['next']}"
                                 for i, r in enumerate(results)]}
        record("C2", "STAMPEDE", f"{n} callers at the same moment, cache expired (cache_ttl_seconds={SHORT_TTL})",
               "exactly 1 DB call, every caller gets a next run", summary_res,
               "PASS" if db_calls == 1 and no_run == 0 else "FAIL",
               f"{db_calls} DB calls, {no_run} callers with no next run")

        # D1 LOCK BUSY + OLD CACHE -----------------------------------------------
        make_stale()
        tt = CustomCalendarTimetable(**good_args, cache_ttl_seconds=SHORT_TTL)
        with _HoldLock(tt):
            res = _call(tt)
        record("D1", "LOCK BUSY + OLD CACHE", "held the advisory lock from a 2nd connection, cache expired",
               "old dates returned, 'already in progress' logged, no DB call", res,
               "PASS" if "LOCK-BUSY" in res["path"] and "DB" not in res["path"] and res["next"] else "FAIL")
        _reset(gkey)

        # D2 LOCK BUSY + NO CACHE -------------------------------------------------
        tt = CustomCalendarTimetable(**good_args)
        tt._read_metadata_cache = lambda: None            # this object ignores the Variable
        with _HoldLock(tt):
            res = _call(tt)
        record("D2", "LOCK BUSY + NO CACHE", "held the advisory lock, this call ignores the Variable, RAM cleared",
               "code predicts NO next run (a DAG would get no run until the scheduler asks again)", res,
               risk("LOCK-BUSY" in res["path"] and res["next"] is None))
        _reset(gkey)

        # D3 DB UNREACHABLE + OLD CACHE ------------------------------------------
        make_stale()
        tt = CustomCalendarTimetable(**good_args, postgres_conn_id=BAD_CONN_ID, cache_ttl_seconds=SHORT_TTL)
        res = _call(tt)
        if res["next"] is not None and "DB" not in res["path"]:
            st, det = "PASS", "the failed DB connection was handled and the old dates were used"
        elif res["err"]:
            st, det = "FAIL", ("the connection error was NOT caught by the plugin, so the old dates were not used "
                               "(the plugin only catches psycopg2/SQLAlchemy errors, ValueError and OSError)")
        else:
            st, det = "FAIL", "no next run although old dates were cached"
        record("D3", "DB UNREACHABLE + OLD CACHE", f"plugin built with postgres_conn_id={BAD_CONN_ID!r}, cache expired",
               "old dates returned, error logged", res, st, det)
        _reset(gkey)

        # D4 0 ROWS OVER A GOOD CACHE --------------------------------------------
        tt = CustomCalendarTimetable(run_calendar=f"{DUMMY_PREFIX}_d4", cache_ttl_seconds=60)
        k = tt._metadata_key(); dummy_keys.add(k); _reset(k)
        future = [date.today() + timedelta(days=i) for i in range(1, 30)]
        _var_set(k, _cache_json(future, time.time() - 3600))   # valid, but older than its 60 s TTL
        res = _call(tt)
        deleted = _var_get(k) is None
        record("D4", "0 ROWS OVER A GOOD CACHE", f"{k} holds valid but expired dates; the DB has none for it",
               "code predicts: good cache DELETED and error raised (all DAGs on it get no run for 60 min)", res,
               risk("0-ROWS" in res["path"] and deleted), f"Variable deleted: {'yes' if deleted else 'no'}")
        _reset(k)

        # E1-E3 INVALID CACHE ------------------------------------------------------
        bad = {
            "E1": ("BAD JSON", "not json {"),
            "E2": ("WRONG VERSION", _cache_json(future, time.time(), version=1)),
            "E3": ("FUTURE fetched_at", _cache_json(future, time.time() + 86400)),
        }
        for cid, (title, value) in bad.items():
            tt = CustomCalendarTimetable(run_calendar=f"{DUMMY_PREFIX}_{cid.lower()}")
            k = tt._metadata_key(); dummy_keys.add(k); _reset(k)
            _var_set(k, value)
            res = _call(tt)
            record(cid, title, f"wrote an invalid cache into {k}",
                   "'Ignoring invalid metadata cache' logged, cache not used, goes to the DB", res,
                   "PASS" if "INVALID-CACHE" in res["path"] and "DB" in res["path"] else "FAIL")
            _reset(k)

        # E4 VALID HAND-WRITTEN CACHE ----------------------------------------------
        tt = CustomCalendarTimetable(run_calendar=f"{DUMMY_PREFIX}_e4")
        k = tt._metadata_key(); dummy_keys.add(k); _reset(k)
        made_up = [date.today() + timedelta(days=d) for d in (3, 10, 17)]
        _var_set(k, _cache_json(made_up, time.time()))
        res = _call(tt)
        got = _date_of(res["next"], tt)
        record("E4", "VALID HAND-WRITTEN CACHE", f"wrote a correct cache with made-up dates {made_up[0]}, ... into {k}",
               f"plugin uses those dates (next run on {made_up[0]}), no DB call", res,
               "PASS" if res["path"] == ["VARIABLE"] and got == made_up[0] else "FAIL")
        _reset(k)

        # E5 KEY COLLISION ------------------------------------------------------------
        t1 = CustomCalendarTimetable(run_calendar=f"{DUMMY_PREFIX}_a_b")
        t2 = CustomCalendarTimetable(run_calendar=f"{DUMMY_PREFIX}_a", exclude_calendar="b")
        k1, k2 = t1._metadata_key(), t2._metadata_key()
        dummy_keys.update({k1, k2}); _reset(k1); _reset(k2)
        collide = [date.today() + timedelta(days=d) for d in (5, 12)]
        _var_set(k1, _cache_json(collide, time.time()))
        res = _call(t2)
        got = _date_of(res["next"], t2)
        record("E5", "KEY COLLISION", f"cache written for run {t1.run_calendar!r}; asked for run {t2.run_calendar!r} "
                                      f"+ exclude 'b'",
               "code predicts: same key, so it gets the other calendar's dates", res,
               risk(k1 == k2 and got == collide[0]), f"keys: {k1} | {k2}  ({'same' if k1 == k2 else 'different'})")
        _reset(k1); _reset(k2)

    finally:
        # clean up dummy Variables and this pod's memory
        left = [k for k in dummy_keys if not _var_delete(k) and _var_get(k) is not None]
        for k in dummy_keys:
            _reset(k)
        _reset(gkey)
        if left:
            log.info(f"[CACHE-FAILURE-TEST] could not delete dummy Variables (harmless, delete in Admin -> "
                     f"Variables): {', '.join(sorted(left))}")

    # summary ---------------------------------------------------------------------
    w = max(len(r["title"]) for r in rows)
    lines = [f"  {'':<3} {'TEST':<{w}} {'PATH TAKEN':<40} {'NEXT RUN':<27} RESULT"]
    for r in rows:
        lines.append(f"  {r['cid']:<3} {r['title']:<{w}} {' -> '.join(r['res']['path'])[:40]:<40} "
                     f"{str(r['res']['next'] or ('ERROR' if r['res']['err'] else 'NONE')):<27} {r['status']}")
    log.info("[CACHE-FAILURE-TEST] SUMMARY\n" + "\n".join(lines))

    count = lambda s: sum(1 for r in rows if r["status"] == s)
    fails = [r for r in rows if r["status"] == "FAIL"]
    out = log.error if fails else log.warning
    out(BAR)
    out(f"██  >>> CACHE FAILURE TEST RESULT <<<   PASS {count('PASS')}   FAIL {count('FAIL')}   "
        f"RISK CONFIRMED {count('RISK CONFIRMED')}   RISK NOT SEEN {count('RISK NOT SEEN')}")
    for r in rows:
        if r["status"] in ("FAIL", "RISK CONFIRMED"):
            out(f"██  {r['status']:<15} {r['cid']} {r['title']}: {r['detail'] or ' -> '.join(r['res']['path'])}")
    out(BAR)
    return {r["cid"]: r["status"] for r in rows}


with DAG(
    dag_id=DAG_ID,
    schedule="@once",                 # runs once on deploy; click Trigger to run again
    start_date=START_DATE,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["calendar-test", "cache-failure-test"],
    doc_md=__doc__,
    default_args={"retries": 0},
) as dag:
    PythonOperator(task_id="cache_failure_test", python_callable=cache_failure_test)
