"""
CALENDAR PLUGIN - FULL TEST SUITE   (new plugin, 31 Dec 2026; plugin code NOT changed)

DAG name to search:  calendar_plugin_full_suite
  * runs once after deploy; click "Trigger" to run it again
  * one task per test (own box in the Grid, own log), grouped like the sheet tabs; "summary" at the end
  * tasks run one after another (each in its own pod, like a fresh scheduler process); one failing test
    does not stop the rest. Expect roughly 30-60 minutes for all tests.
  * timezone tests are in the separate DAG calendar_timezone_test

Groups (sheet tab)                     Tests
  ram       RAM cache test cases        RAM-01 .. RAM-16
  refresh   Cache refresh               REF-01 .. REF-04
  variable  Variable test cases         VAR-01 .. VAR-17 (VAR-07/08 in ttl, VAR-18 = blank_none)
  ttl       Variable test cases         TTL-01 .. TTL-04 (global TTL, faked inside the task only)
  db        DB test cases               DB-01 .. DB-05
  function  Function and audit          FN-01 .. FN-06, AUD-01 .. AUD-06
  backoff   Back-off test cases         BO-01 .. BO-05
  e2e       Fresh end-to-end test       FT-01 .. FT-04
  ntt       Retest - NTT fixes          RT-00 (plugin can be created - runs first, without workaround),
                                        RT-01, RT-12, RT-15 (other RT ids are covered by the tests above;
                                        each task log lists the RT id it covers)

Not possible inside a DAG (do by hand): RT-01 scheduler proof (existing DAG + emptied calendar, watch the
scheduler), load test (calendar_load_v6_default_pool), deactivating a calendar in the UI (then fill
INACTIVE_CALENDAR and run again).

SAFE
  * Broken or fake data only on dummy calendar names (DUMMY_PREFIX..., must NOT exist in the calendar DB);
    every test deletes what it wrote.
  * The global Variable calendar_cache_ttl_seconds is NEVER changed: it is faked inside the task only.
  * Real calendars (RUN_CALENDAR, EXCLUDE_CALENDAR) are only read and refreshed with their real dates.
  * Direct GET_RUN_DATES / catalog queries are rolled back (no audit rows from them).
"""
from datetime import date, datetime, timedelta, timezone
import json
import logging
import threading
import time

from airflow.sdk import DAG, TaskGroup
from airflow.providers.standard.operators.python import PythonOperator

import custom_calendar_timetable as calendar_plugin
from custom_calendar_timetable import CustomCalendarTimetable

# ====================== FILL IN HERE ======================
RUN_CALENDAR = "prf_nyse_business_next_day"     # REAL active calendar with future dates
EXCLUDE_CALENDAR = "nyse_holidays"              # REAL active exclude calendar
INACTIVE_CALENDAR = ""        # an INACTIVE test calendar (e.g. zz_test_inactive_run); "" = skip that part
PAST_ONLY_CALENDAR = ""       # an ACTIVE calendar whose dates are all in the past; "" = skip that part
TEST_SCHEMA = ""              # RT-12: TEST schema with get_run_dates + calendar tables but NO audit_log; "" = skip
CONN_ID = "calendar_db"
BAD_CONN_ID = "calendar_suite_no_such_conn"     # a connection id that does NOT exist
CALENDAR_SCHEMA = "calendar"
AIRFLOW_DEPLOYMENT = "lab"
DUMMY_PREFIX = "zz_suite"     # dummy calendar names start with this; must NOT exist in the calendar DB
WORKAROUND_ZIP_BUG = True     # True: inside the TEST pods only, give the plugin a zip() that ignores the stray
                              # False in zip(..., False) (plugin bug, 31 Dec 2026), so the rest of the new code can
                              # be tested. The plugin file is NOT changed; real DAGs still fail until NTT fixes it.
                              # Test rt00_plugin_constructs always runs WITHOUT the workaround and shows the bug.
# ==========================================================

DAG_ID = "calendar_plugin_full_suite"
START_DATE = datetime(2026, 12, 1, tzinfo=timezone.utc)
log = logging.getLogger("airflow.task")
BAR = "█" * 100
TODAY = date.today()
DAY = 86400
TTL_VAR = "calendar_cache_ttl_seconds"
MARKS = (("Skipping GET_RUN_DATES", "BACKOFF"), ("Ignoring invalid metadata cache", "INVALID"),
         ("Cache refreshed from variable", "VARIABLE"), ("already in progress", "LOCK-BUSY"),
         ("Failed to get connection via PostgresHook", "CONN-FALLBACK"),
         ("Unable to retrieve Postgres connection", "NO-CONN"),
         ("Invoking GET_RUN_DATES", "DB"), ("record_count=0", "0-ROWS"),
         ("functional error", "FUNCTIONAL-ERROR"), ("Unable to record GET_RUN_DATES audit", "AUDIT-FAILED"),
         ("Unable to refresh calendar", "REFRESH-ERROR"), ("Deleted metadata cache entry", "VARIABLE-DELETED"))
_ABSENT = object()
_FAKE_TTL = {"value": _ABSENT}
_ORIGINAL_READ = calendar_plugin.CustomCalendarTimetable.__dict__["_read_metadata_variable"]
TESTS = []          # (task_id, ids, group, function)


def test(ids, group, task_id):
    def wrap(fn):
        TESTS.append((task_id, ids, group, fn))
        return fn
    return wrap


# ================================================================== helpers
def _sdk_variable():
    from airflow.sdk import Variable as SdkVariable
    return SdkVariable


from contextlib import contextmanager as _contextmanager


@_contextmanager
def _task_session(scoped=True):
    """Airflow 3 blocks direct metadata-DB sessions inside tasks ('Session must be set before!'). The plugin's
    Variable calls are already routed through the task-safe API above, so they do not need the session."""
    yield None


def _prepare():
    """For THIS task process only: task-safe Variable writes, and a fakeable global TTL."""
    calendar_plugin.create_session = _task_session
    SdkVariable = _sdk_variable()
    missing = object()

    class TaskSafeVariable:
        @staticmethod
        def get(key, default_var=missing, deserialize_json=False, **kw):
            if default_var is missing:
                return SdkVariable.get(key, deserialize_json=deserialize_json)
            return SdkVariable.get(key, default=default_var, deserialize_json=deserialize_json)

        @staticmethod
        def set(key, value, description=None, serialize_json=False, **kw):
            return SdkVariable.set(key, value, description=description, serialize_json=serialize_json)

        @staticmethod
        def delete(key, **kw):
            return SdkVariable.delete(key) if hasattr(SdkVariable, "delete") else None

    calendar_plugin.Variable = TaskSafeVariable

    def read(key):
        if key == TTL_VAR:
            return None if _FAKE_TTL["value"] is _ABSENT else _FAKE_TTL["value"]
        try:
            return _ORIGINAL_READ.__func__(key)
        except Exception:
            return SdkVariable.get(key, default=None)

    calendar_plugin.CustomCalendarTimetable._read_metadata_variable = staticmethod(read)


import builtins as _builtins


def _zip_without_bools(*iterables, strict=False):
    return _builtins.zip(*[i for i in iterables if not isinstance(i, bool)], strict=strict)


def _set_zip_workaround(on):
    if on:
        calendar_plugin.zip = _zip_without_bools        # module global shadows the built-in, this pod only
    else:
        calendar_plugin.__dict__.pop("zip", None)


def _new_process():
    """Every task starts like a fresh scheduler process: empty memory, no back-off."""
    with calendar_plugin._PROCESS_CACHE_LOCK:
        calendar_plugin._PROCESS_CACHE.clear()
    with calendar_plugin._EMPTY_RESULT_BACKOFF_LOCK:
        calendar_plugin._EMPTY_RESULT_BACKOFF.clear()
    _FAKE_TTL["value"] = _ABSENT
    _set_zip_workaround(WORKAROUND_ZIP_BUG)


def _fake_ttl(value):
    _FAKE_TTL["value"] = value


def _tt(run, exclude=None, **kw):
    _prepare()
    kw.setdefault("airflow_deployment", AIRFLOW_DEPLOYMENT)
    kw.setdefault("calendar_schema", CALENDAR_SCHEMA)
    return CustomCalendarTimetable(run_calendar=run, exclude_calendar=exclude, **kw)


def _dummy(name, exclude=None, **kw):
    tt = _tt(f"{DUMMY_PREFIX}_{name}", exclude, **kw)
    _reset(tt)
    return tt


def _reset(tt):
    key = tt._metadata_key()
    with calendar_plugin._PROCESS_CACHE_LOCK:
        calendar_plugin._PROCESS_CACHE.pop(key, None)
    with calendar_plugin._EMPTY_RESULT_BACKOFF_LOCK:
        for k in [k for k in calendar_plugin._EMPTY_RESULT_BACKOFF if k[0] == key]:
            calendar_plugin._EMPTY_RESULT_BACKOFF.pop(k, None)


def _mem(tt):
    with calendar_plugin._PROCESS_CACHE_LOCK:
        return calendar_plugin._PROCESS_CACHE.get(tt._metadata_key())


def _set_mem_expiry(tt, expires_at):
    with calendar_plugin._PROCESS_CACHE_LOCK:
        cur = calendar_plugin._PROCESS_CACHE.get(tt._metadata_key())
        if cur:
            calendar_plugin._PROCESS_CACHE[tt._metadata_key()] = (expires_at, cur[1])


def _backoff(tt):
    with calendar_plugin._EMPTY_RESULT_BACKOFF_LOCK:
        return calendar_plugin._EMPTY_RESULT_BACKOFF.get((tt._metadata_key(), tt._empty_result_backoff_steps_seconds))


def _expire_backoff(tt):
    bk = (tt._metadata_key(), tt._empty_result_backoff_steps_seconds)
    with calendar_plugin._EMPTY_RESULT_BACKOFF_LOCK:
        cur = calendar_plugin._EMPTY_RESULT_BACKOFF.get(bk)
        if cur:
            calendar_plugin._EMPTY_RESULT_BACKOFF[bk] = (time.time() - cur[1] - 1, cur[1])


def _write(key, dates, fetched_at, version=None):
    _sdk_variable().set(key, json.dumps({
        "version": calendar_plugin._CACHE_FORMAT_VERSION if version is None else version,
        "fetched_at": fetched_at, "dates": [d.isoformat() for d in dates]}))


def _write_raw(key, text):
    _sdk_variable().set(key, text)


def _var(key):
    try:
        return _sdk_variable().get(key, default=None)
    except Exception:
        return None


def _var_json(key):
    raw = _var(key)
    try:
        return json.loads(raw) if raw else None
    except Exception:
        return None


def _drop(tt_or_key):
    key = tt_or_key if isinstance(tt_or_key, str) else tt_or_key._metadata_key()
    if not isinstance(tt_or_key, str):
        _reset(tt_or_key)
    try:
        _sdk_variable().delete(key)
    except Exception:
        pass


def _future(*days):
    return [TODAY + timedelta(days=d) for d in days]


def _past(*days):
    return [TODAY - timedelta(days=d) for d in days]


class _Capture(logging.Handler):
    def __init__(self):
        super().__init__(logging.INFO)
        self.lines, self.thread = [], threading.get_ident()

    def emit(self, record):
        if record.thread == self.thread:
            self.lines.append(record.getMessage())


def _ask(tt, run_after_only=True):
    """Ask for the next run exactly as the scheduler does."""
    from airflow.timetables.base import TimeRestriction
    plugin_log = calendar_plugin.log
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
    except Exception as exc:                          # must never happen with the new plugin
        err = f"{type(exc).__name__}: {exc}"
    finally:
        plugin_log.removeHandler(cap)
    text = "\n".join(cap.lines)
    path = [n for m, n in MARKS if m in text] or (["MEMORY"] if err is None and nxt is not None else ["-"])
    return {"ms": round((time.perf_counter() - t0) * 1000, 1), "next": nxt, "err": err, "path": path,
            "lines": cap.lines, "db_calls": text.count("Invoking GET_RUN_DATES")}


def _fmt(r):
    return (f"path {' -> '.join(r['path'])}  {r['ms']} ms  next run: "
            f"{r['next'] or ('EXCEPTION ' + r['err'] if r['err'] else 'NONE')}")


def _day(r):
    return r["next"].date() if r and r.get("next") else None


def _push(ctx, key, value):
    ctx["ti"].xcom_push(key=key, value=value)


def _pull(ctx, task_id, key):
    return ctx["ti"].xcom_pull(task_ids=task_id, key=key)


def R(status, expected, steps, detail=""):
    return {"status": status, "expected": expected, "steps": steps, "detail": detail}


def _make_real_fresh(tt):
    """Make sure the real calendar has a fresh Variable (the plugin refreshes it from the DB if needed)."""
    rec = _var_json(tt._metadata_key())
    if not rec or time.time() - float(rec.get("fetched_at", 0)) > DAY - 600:
        r = _ask(tt)
        if _var_json(tt._metadata_key()) is None:
            raise RuntimeError(f"could not refresh the Variable for {tt.run_calendar}: {_fmt(r)} "
                               f"{' | '.join(l for l in r['lines'] if 'rror' in l)[:300]}")
    _reset(tt)


# ------------------------------------------------------------------ calendar DB helpers
def _db():
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    return PostgresHook(postgres_conn_id=CONN_ID).get_conn()


def _query(sql, params=()):
    """Run a read-only query and roll back. Returns (rows | None, error)."""
    conn = _db()
    try:
        with conn.cursor() as cur:
            try:
                cur.execute(sql, params)
                return cur.fetchall(), None
            except Exception as exc:
                code = getattr(exc, "pgcode", None) or getattr(exc, "sqlstate", None)
                return None, f"[{code}] {str(exc).strip().splitlines()[0]}"
    finally:
        try:
            conn.rollback()
        except Exception:
            pass
        conn.close()


def _function(run, exclude, schema=CALENDAR_SCHEMA):
    rows, err = _query(f"SELECT * FROM {schema}.get_run_dates(%s::varchar, %s::varchar)", (run, exclude))
    return ([r[0] for r in rows] if rows is not None else None), err


def _table_dates(name):
    rows, err = _query(f"SELECT d.calendar_date FROM {CALENDAR_SCHEMA}.calendar_date d "
                       f"JOIN {CALENDAR_SCHEMA}.calendar c ON c.calendar_id = d.calendar_id "
                       f"WHERE c.calendar_name = %s AND d.calendar_date BETWEEN %s AND %s ORDER BY 1",
                       (name, TODAY - timedelta(days=3650), TODAY + timedelta(days=3650)))
    return [r[0] for r in rows] if rows is not None else None


def _audit_rows(names, since):
    rows, err = _query(f"SELECT resource_type, resource_name, action, performed_by, performed_at "
                       f"FROM {CALENDAR_SCHEMA}.audit_log WHERE resource_name = ANY(%s) AND performed_at >= %s "
                       f"ORDER BY performed_at", (list(names), since))
    if err:
        raise RuntimeError(f"cannot read audit_log: {err}")
    return rows


def _now_utc():
    return datetime.now(timezone.utc)


# ================================================================== plugin can be created at all
@test("RT-00", "ntt", "rt00_plugin_constructs")
def rt00_plugin_constructs(ctx):
    _set_zip_workaround(False)
    steps, errors = [], []
    for label, kw in (("default back-off (5,10,20,40,60)", {}),
                      ("run + exclude", {"exclude_calendar": EXCLUDE_CALENDAR}),
                      ("single back-off [15]", {"empty_result_backoff_minutes": [15]})):
        try:
            CustomCalendarTimetable(run_calendar=RUN_CALENDAR, **kw)
            steps.append((label, "created"))
        except Exception as exc:
            steps.append((label, f"{type(exc).__name__}: {exc}"))
            errors.append(f"{type(exc).__name__}: {exc}")
    _set_zip_workaround(WORKAROUND_ZIP_BUG)
    return R("FAIL" if errors else "PASS",
             "CustomCalendarTimetable(...) can be created (this is what every calendar DAG does when it loads)",
             steps,
             (f"PLUGIN BUG: {errors[0]}. In __init__ the back-off check calls zip(..., False): False is taken as a "
              f"3rd iterable. Fix: zip(empty_result_backoff_minutes, empty_result_backoff_minutes[1:], strict=False). "
              f"Until fixed, EVERY DAG using CustomCalendarTimetable fails to load"
              + (" (the other tests below run with a test-only workaround)" if WORKAROUND_ZIP_BUG else ""))
             if errors else "OK")


# ================================================================== RAM
@test("RAM-01", "ram", "ram01_empty")
def ram01_empty(ctx):
    tt = _dummy("ram01")
    try:
        _write(tt._metadata_key(), _future(3, 10), time.time() - 60)
        before = _mem(tt)
        r = _ask(tt)
        after = _mem(tt)
    finally:
        _drop(tt)
    ok = before is None and r["path"] == ["VARIABLE"] and after is not None
    return R("PASS" if ok else "FAIL", "memory empty -> next layer (Variable) -> memory filled",
             [("memory before", "EMPTY" if before is None else "FILLED"), ("ask", _fmt(r)),
              ("memory after", f"FILLED, {len(after[1].dates)} dates" if after else "EMPTY")])


@test("RAM-02", "ram", "ram02_fresh")
def ram02_fresh(ctx):
    tt = _dummy("ram02")
    try:
        _write(tt._metadata_key(), _future(3, 10), time.time() - 60)
        r1, r2 = _ask(tt), _ask(tt)
    finally:
        _drop(tt)
    ok = r1["path"] == ["VARIABLE"] and r2["path"] == ["MEMORY"] and r1["next"] == r2["next"]
    return R("PASS" if ok else "FAIL", "2nd ask answered from memory, same next run, no plugin log lines",
             [("ask 1", _fmt(r1)), ("ask 2", _fmt(r2))])


@test("RAM-03", "ram", "ram03_expiry_time")
def ram03_expiry_time(ctx):
    tt = _dummy("ram03")
    fetched = time.time() - 3600
    try:
        _write(tt._metadata_key(), _future(3, 10), fetched)
        r = _ask(tt)
        m = _mem(tt)
    finally:
        _drop(tt)
    want = fetched + DAY
    ok = m is not None and abs(m[0] - want) < 5
    return R("PASS" if ok else "FAIL", "memory expiry = fetched_at + TTL (24 h)",
             [("ask", _fmt(r)), ("memory expires in", f"{(m[0] - time.time()) / 3600:.2f} h" if m else "-"),
              ("expected", f"{(want - time.time()) / 3600:.2f} h")])


@test("RAM-04", "ram", "ram04_stale")
def ram04_stale(ctx):
    tt = _dummy("ram04")
    try:
        _write(tt._metadata_key(), _future(3, 10), time.time() - 60)
        r1 = _ask(tt)
        _set_mem_expiry(tt, time.time() - 1)
        r2 = _ask(tt)
        m = _mem(tt)
    finally:
        _drop(tt)
    ok = r2["path"] == ["VARIABLE"] and m is not None and m[0] > time.time()
    return R("PASS" if ok else "FAIL", "expired memory entry skipped, Variable read again, memory refilled",
             [("ask 1", _fmt(r1)), ("after memory set to expired", _fmt(r2))])


@test("RAM-05", "ram", "ram05_separate_keys")
def ram05_separate_keys(ctx):
    a, ab = _dummy("ram05"), _dummy("ram05", exclude=f"{DUMMY_PREFIX}_ram05_excl")
    try:
        _write(a._metadata_key(), _future(3, 4, 5), time.time() - 60)
        _write(ab._metadata_key(), _future(3, 5), time.time() - 60)
        r1, r2, r3 = _ask(a), _ask(ab), _ask(a)
    finally:
        _drop(a); _drop(ab)
    ok = r1["path"] == ["VARIABLE"] and r2["path"] == ["VARIABLE"] and r3["path"] == ["MEMORY"]
    return R("PASS" if ok else "FAIL", "run-only and run+exclude cached separately",
             [("run only", _fmt(r1)), ("run + exclude", _fmt(r2)), ("run only again", _fmt(r3)),
              ("keys", f"{a._metadata_key()} | {ab._metadata_key()}")])


@test("RAM-06 / RT-08", "ram", "ram06_ignores_dag_ttl")
def ram06_ignores_dag_ttl(ctx):
    normal = _dummy("ram06")
    try:
        _write(normal._metadata_key(), _future(3, 10), time.time() - 60)
        r1 = _ask(normal)
        time.sleep(2)
        short = _tt(normal.run_calendar, cache_ttl_seconds=1)
        r2 = _ask(short)
    finally:
        _drop(normal)
    risk = r2["path"] == ["MEMORY"]
    return R("RISK" if risk else "PASS", "code predicts: memory ignores the DAG's own cache_ttl_seconds",
             [("ask with default TTL", _fmt(r1)), ("ask with cache_ttl_seconds=1 after 2 s", _fmt(r2))],
             "answered from memory although older than the DAG's 1 s TTL (NTT: next phase)" if risk else
             "DAG TTL honoured")


@test("RAM-07", "ram", "ram07_grace_period")
def ram07_grace_period(ctx):
    tt = _dummy("ram07")
    try:
        _write(tt._metadata_key(), _future(3, 10), time.time() - (DAY - 10))     # expires in 10 s
        r = _ask(tt)
        m = _mem(tt)
    finally:
        _drop(tt)
    left = (m[0] - time.time()) if m else None
    ok = left is not None and left >= 55
    return R("PASS" if ok else "FAIL", "memory keeps dates at least 60 s even when they expire sooner",
             [("ask (cache expires in 10 s)", _fmt(r)), ("memory expires in", f"{left:.0f} s" if left else "-")])


@test("RAM-08", "ram", "ram08_after_variable_update")
def ram08_after_variable_update(ctx):
    tt = _dummy("ram08")
    d1, d2 = _future(3, 10), _future(2, 9)
    try:
        _write(tt._metadata_key(), d1, time.time() - 60)
        r1 = _ask(tt)
        _write(tt._metadata_key(), d2, time.time() - 5)
        r2 = _ask(tt)
    finally:
        _drop(tt)
    risk = _day(r2) == d1[0]
    return R("RISK" if risk else "PASS", "code predicts: a running process keeps the old dates from memory",
             [("ask (dates A)", _fmt(r1)), ("Variable updated to dates B, ask", _fmt(r2))],
             "calendar change not seen until memory expires (up to 24 h) or restart" if risk else "new dates seen")


@test("RAM-09", "ram", "ram09_calendar_runs_out")
def ram09_calendar_runs_out(ctx):
    tt = _dummy("ram09")
    try:
        _write(tt._metadata_key(), _past(2, 1), time.time() - 60)
        r = _ask(tt)
    finally:
        _drop(tt)
    warned = any(("no future" in l.lower()) or ("no active data" in l.lower()) for l in r["lines"])
    risk = r["next"] is None and not warned
    return R("RISK" if risk else "PASS", "only past dates cached: no run - is it logged?",
             [("Variable with only past dates", _fmt(r))],
             "no run and no warning (silent stop) - calendar health check recommended" if risk else "warned")


@test("RAM-10 / RT-18", "ram", "ram10_empty_date_list")
def ram10_empty_date_list(ctx):
    tt = _dummy("ram10")
    try:
        _write(tt._metadata_key(), [], time.time() - 30)
        r = _ask(tt)
    finally:
        _drop(tt)
    ok = "VARIABLE" not in r["path"] and "DB" in r["path"]
    return R("PASS" if ok else "RISK", "empty dates list in the Variable is NOT used; plugin goes to the DB",
             [("Variable dates = []", _fmt(r))], "fixed: empty list ignored" if ok else "empty list used")


@test("RAM-11 / RT-19", "ram", "ram11_unsorted_dates")
def ram11_unsorted_dates(ctx):
    tt = _dummy("ram11")
    d = _future(9, 2, 2, 6)
    try:
        _write(tt._metadata_key(), d, time.time() - 30)
        r = _ask(tt)
    finally:
        _drop(tt)
    risk = _day(r) == d[0]
    return R("RISK" if risk else "PASS", "code predicts: first future date in list order, not the earliest",
             [(f"Variable order {[x.isoformat() for x in d]}", _fmt(r))],
             f"picked {_day(r)}, earliest {min(d)} (LOW RISK, not fixed)" if risk else "sorted")


@test("RAM-12 / VAR-18 / RT-06", "ram", "ram12_blank_vs_none")
def ram12_blank_vs_none(ctx):
    a = _dummy("ram12")
    b = _tt(a.run_calendar, "")
    try:
        _write(a._metadata_key(), _future(3, 10), time.time() - 60)
        r1, r2 = _ask(a), _ask(b)
    finally:
        _drop(a)
    ok = (a._metadata_key() == b._metadata_key() and a._lock_id() == b._lock_id()
          and b.exclude_calendar is None and r2["path"] == ["MEMORY"])
    return R("PASS" if ok else "FAIL", "'' and None: same key, same lock id, shared memory entry",
             [("exclude=None", _fmt(r1)), ("exclude=''", _fmt(r2)),
              ("lock ids", f"{a._lock_id()} | {b._lock_id()}")])


@test("RAM-13", "ram", "ram13_shared_across_run_times")
def ram13_shared_across_run_times(ctx):
    a = _dummy("ram13", run_time="06:00")
    b = _tt(a.run_calendar, run_time="18:00")
    try:
        _write(a._metadata_key(), _future(3, 10), time.time() - 60)
        r1, r2 = _ask(a), _ask(b)
    finally:
        _drop(a)
    ok = r2["path"] == ["MEMORY"] and _day(r1) == _day(r2) and r1["next"] != r2["next"]
    return R("PASS" if ok else "FAIL", "same calendar, different run times: one memory entry, own run time each",
             [("06:00", _fmt(r1)), ("18:00", _fmt(r2))])


@test("RAM-14", "ram", "ram14_stale_fallback_lock_busy")
def ram14_stale_fallback_lock_busy(ctx):
    tt = _dummy("ram14")
    old = _future(4, 11)
    holder = _db()
    try:
        _write(tt._metadata_key(), old, time.time() - (DAY + 3600))             # expired
        with holder.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_xact_lock(%s)", (tt._lock_id(),))
            held = cur.fetchone()[0]
        r = _ask(tt)
        m = _mem(tt)
    finally:
        try:
            holder.rollback()
        except Exception:
            pass
        holder.close()
        _drop(tt)
    left = (m[0] - time.time()) if m else None
    ok = held and "LOCK-BUSY" in r["path"] and _day(r) == old[0] and left is not None and left <= 65
    return R("PASS" if ok else "FAIL",
             "another process holds the refresh lock: expired dates used, retried after about 60 s",
             [("lock held by a 2nd connection", str(held)), ("ask (cache expired)", _fmt(r)),
              ("memory expires in", f"{left:.0f} s" if left else "-")],
             "note: no limit on how old the fallback dates can be")


@test("RAM-15", "ram", "ram15_shared_list_mutation")
def ram15_shared_list_mutation(ctx):
    tt = _dummy("ram15")
    try:
        _write(tt._metadata_key(), _future(3, 10), time.time() - 60)
        _ask(tt)
        dates = _mem(tt)[1].dates
        try:
            dates[0] = date(2000, 1, 1)
            changed = True
        except TypeError:
            changed = False
    finally:
        _drop(tt)
    return R("FAIL" if changed else "PASS", "cached dates cannot be changed by a caller (tuple)",
             [("type", type(dates).__name__), ("change attempt", "changed!" if changed else "TypeError (blocked)")])


@test("RAM-16", "ram", "ram16_large_calendar")
def ram16_large_calendar(ctx):
    tt = _dummy("ram16")
    big = [TODAY + timedelta(days=i) for i in range(1, 20001)]
    try:
        _write(tt._metadata_key(), big, time.time() - 60)
        r1 = _ask(tt)
        t0 = time.perf_counter()
        for _ in range(100):
            _ask(tt)
        avg = (time.perf_counter() - t0) * 10
    finally:
        _drop(tt)
    return R("PASS" if avg < 20 else "RISK", "memory lookups stay fast for a 20,000-date calendar",
             [("first ask", _fmt(r1)), ("100 memory asks", f"avg {avg:.2f} ms")])


# ================================================================== refresh
@test("REF-01", "refresh", "ref01_same_process_keeps_old")
def ref01_same_process_keeps_old(ctx):
    tt = _dummy("ref01")
    d1, d2 = _future(3, 10), _future(2, 9)
    try:
        _write(tt._metadata_key(), d1, time.time() - 60)
        r1 = _ask(tt)
        _write(tt._metadata_key(), d2, time.time() - 5)
        r2 = _ask(tt)
    finally:
        _drop(tt)
    ok = _day(r2) == d1[0]
    return R("PASS" if ok else "FAIL", "Variable updated: a running process keeps the old dates (by design)",
             [("ask (A)", _fmt(r1)), ("after update to B", _fmt(r2))],
             "calendar fix not seen by a running process for up to 24 h")


@test("REF-02", "refresh", "ref02_same_process_after_delete")
def ref02_same_process_after_delete(ctx):
    tt = _dummy("ref02")
    d1 = _future(3, 10)
    try:
        _write(tt._metadata_key(), d1, time.time() - 60)
        r1 = _ask(tt)
        _drop(tt.run_calendar and tt._metadata_key())
        r2 = _ask(tt)
    finally:
        _drop(tt)
    ok = _day(r2) == d1[0] and r2["path"] == ["MEMORY"]
    return R("PASS" if ok else "FAIL", "deleting the Variable does not change a running process",
             [("ask", _fmt(r1)), ("after Variable deleted", _fmt(r2))],
             "deleting the Variable alone is not enough; restart or memory expiry needed")


@test("REF-03", "refresh", "ref03_new_process_gets_new")
def ref03_new_process_gets_new(ctx):
    tt = _dummy("ref03")
    d1, d2 = _future(3, 10), _future(2, 9)
    try:
        _write(tt._metadata_key(), d1, time.time() - 60)
        _ask(tt)
        _write(tt._metadata_key(), d2, time.time() - 5)
        _new_process()                                                  # restart
        _prepare()
        r = _ask(tt)
    finally:
        _drop(tt)
    ok = _day(r) == d2[0] and r["path"] == ["VARIABLE"]
    return R("PASS" if ok else "FAIL", "a restarted process gets the new dates", [("after restart", _fmt(r))])


@test("REF-04", "refresh", "ref04_after_memory_expiry")
def ref04_after_memory_expiry(ctx):
    tt = _dummy("ref04")
    d1, d2 = _future(3, 10), _future(2, 9)
    try:
        _write(tt._metadata_key(), d1, time.time() - 60)
        _ask(tt)
        _write(tt._metadata_key(), d2, time.time() - 5)
        _set_mem_expiry(tt, time.time() - 1)
        r = _ask(tt)
    finally:
        _drop(tt)
    ok = _day(r) == d2[0] and r["path"] == ["VARIABLE"]
    return R("PASS" if ok else "FAIL", "without restart, new dates once the memory entry expires",
             [("after memory expiry", _fmt(r))], "up to 24 h with the default TTL")


# ================================================================== variable
@test("VAR-01", "variable", "var01_fresh")
def var01_fresh(ctx):
    tt = _tt(RUN_CALENDAR)
    _make_real_fresh(tt)
    r = _ask(tt)
    ok = r["path"] == ["VARIABLE"] and r["db_calls"] == 0 and r["next"] is not None
    return R("PASS" if ok else "FAIL", "fresh Variable used as it is, no DB call", [("ask", _fmt(r))])


@test("VAR-02", "variable", "var02_stale")
def var02_stale(ctx):
    tt = _tt(RUN_CALENDAR)
    _make_real_fresh(tt)
    rec = _var_json(tt._metadata_key()) or {"dates": []}
    _write(tt._metadata_key(), [date.fromisoformat(x) for x in rec["dates"]], time.time() - (DAY + 600))
    r = _ask(tt)
    after = _var_json(tt._metadata_key())
    ok = bool("DB" in r["path"] and after and after["fetched_at"] > time.time() - 120)
    return R("PASS" if ok else "FAIL", "expired Variable refreshed from the DB and rewritten",
             [("ask (Variable 24h10m old)", _fmt(r)),
              ("Variable after", f"fetched {time.time() - after['fetched_at']:.0f} s ago" if after else "missing")])


@test("VAR-03", "variable", "var03_missing")
def var03_missing(ctx):
    tt = _tt(RUN_CALENDAR)
    _drop(tt)
    r = _ask(tt)
    ok = "DB" in r["path"] and _var(tt._metadata_key()) is not None
    return R("PASS" if ok else "FAIL", "no Variable: plugin goes to the DB and writes the Variable",
             [("ask", _fmt(r)), ("Variable after", "present" if _var(tt._metadata_key()) else "missing")])


@test("VAR-04", "variable", "var04_written_format")
def var04_written_format(ctx):
    tt = _tt(RUN_CALENDAR)
    _make_real_fresh(tt)
    rec = _var_json(tt._metadata_key())
    utc_today = _now_utc().date()
    dates = [date.fromisoformat(x) for x in rec["dates"]] if rec else []
    ok = (rec and rec.get("version") == 2 and isinstance(rec.get("fetched_at"), float)
          and dates == sorted(set(dates)) and all(d >= utc_today - timedelta(days=1) for d in dates))
    return R("PASS" if ok else "FAIL", "version 2, float fetched_at, sorted unique ISO dates, no past dates",
             [("key", tt._metadata_key()), ("content", f"version {rec and rec.get('version')}, "
                                                        f"{len(dates)} dates {dates[:1]}..{dates[-1:]}")])


@test("VAR-05", "variable", "var05_shared_refresh")
def var05_shared_refresh(ctx):
    tt = _tt(RUN_CALENDAR)
    _drop(tt)
    r = _ask(tt)
    rec = _var_json(tt._metadata_key())
    _push(ctx, "fetched_at", rec and rec["fetched_at"])
    ok = "DB" in r["path"] and rec is not None
    return R("PASS" if ok else "FAIL", "this pod refreshes the Variable from the DB for everyone",
             [("ask", _fmt(r))])


@test("VAR-06", "variable", "var06_shared_read")
def var06_shared_read(ctx):
    tt = _tt(RUN_CALENDAR)
    r = _ask(tt)
    rec = _var_json(tt._metadata_key())
    written = _pull(ctx, "var05_shared_refresh", "fetched_at")
    ok = r["path"] == ["VARIABLE"] and rec and written and abs(rec["fetched_at"] - written) < 0.001
    return R("PASS" if ok else "FAIL", "another pod reads the Variable written by var05, no DB call",
             [("ask (new pod)", _fmt(r)), ("same fetched_at as var05", str(bool(ok)))])


def _invalid(name, raw):
    tt = _dummy(name)
    try:
        _write_raw(tt._metadata_key(), raw)
        r = _ask(tt)
    finally:
        _drop(tt)
    ok = "INVALID" in r["path"] and "DB" in r["path"]
    return R("PASS" if ok else "FAIL", "'Ignoring invalid metadata cache' logged, not used, plugin goes to the DB",
             [("ask", _fmt(r))], "note: only a WARNING, so a corrupted cache is easy to miss")


@test("VAR-09", "variable", "var09_bad_json")
def var09_bad_json(ctx):
    return _invalid("var09", "abc")


@test("VAR-10", "variable", "var10_wrong_version")
def var10_wrong_version(ctx):
    return _invalid("var10", json.dumps({"version": 1, "fetched_at": time.time() - 60,
                                         "dates": [d.isoformat() for d in _future(3)]}))


@test("VAR-11", "variable", "var11_future_fetched_at")
def var11_future_fetched_at(ctx):
    return _invalid("var11", json.dumps({"version": 2, "fetched_at": time.time() + 3600,
                                         "dates": [d.isoformat() for d in _future(3)]}))


@test("VAR-12", "variable", "var12_bad_date")
def var12_bad_date(ctx):
    return _invalid("var12", json.dumps({"version": 2, "fetched_at": time.time() - 60, "dates": ["2027-13-45"]}))


@test("VAR-13", "variable", "var13_missing_fields")
def var13_missing_fields(ctx):
    return _invalid("var13", json.dumps({"version": 2, "dates": [d.isoformat() for d in _future(3)]}))


@test("VAR-14", "variable", "var14_hand_written_valid")
def var14_hand_written_valid(ctx):
    tt = _dummy("var14")
    try:
        _write(tt._metadata_key(), _future(5, 6), time.time() - 60)
        r = _ask(tt)
    finally:
        _drop(tt)
    ok = r["path"] == ["VARIABLE"] and _day(r) == _future(5)[0]
    return R("PASS" if ok else "FAIL", "a correctly formatted hand-written Variable is trusted",
             [("ask", _fmt(r))], "governance: anyone who can edit Variables can change a schedule for up to 24 h")


@test("VAR-15 / RT-20", "variable", "var15_empty_db_keeps_variable")
def var15_empty_db_keeps_variable(ctx):
    if not PAST_ONLY_CALENDAR.strip():
        return R("SKIPPED", "-", [], "PAST_ONLY_CALENDAR not set (needs an ACTIVE calendar with only past dates)")
    tt = _tt(PAST_ONLY_CALENDAR.strip())
    key = tt._metadata_key()
    original = _var(key)
    try:
        _write(key, _future(3, 10), time.time() - (DAY + 3600))
        r = _ask(tt)
        kept = _var(key) is not None
        b = _backoff(tt)
    finally:
        _reset(tt)
        if original is not None:
            _write_raw(key, original)
        else:
            _drop(key)
    ok = kept and not r["err"] and r["next"] is None and "0-ROWS" in r["path"]
    return R("PASS" if ok else "FAIL", "expired cache + 0 rows: Variable kept, ERROR (record_count=0), back-off, no run",
             [("ask", _fmt(r)), ("after", f"Variable kept {kept}; back-off {b and b[1] // 60} min")])


@test("VAR-16 / RT-07", "variable", "var16_connection_not_found")
def var16_connection_not_found(ctx):
    tt = _dummy("var16", postgres_conn_id=BAD_CONN_ID)
    dates = _future(4, 11)
    try:
        _write(tt._metadata_key(), dates, time.time() - (DAY + 3600))
        r = _ask(tt)
    finally:
        _drop(tt)
    ok = _day(r) == dates[0] and not r["err"] and "NO-CONN" in r["path"]
    return R("PASS" if ok else "FAIL", "expired cache + missing connection: logged, cached dates used",
             [("ask", _fmt(r))], "fixed" if ok else "cached dates not used")


@test("VAR-17 / RT-15", "variable", "var17_key_collision")
def var17_key_collision(ctx):
    a = CustomCalendarTimetable(run_calendar="sat_canada_business_day")
    b = CustomCalendarTimetable(run_calendar="sat_canada", exclude_calendar="business_day")
    ok = a._metadata_key() != b._metadata_key()
    return R("PASS" if ok else "RISK", "different run/exclude combinations never share a key ('|' separator)",
             [("run sat_canada_business_day", a._metadata_key()),
              ("run sat_canada + exclude business_day", b._metadata_key())])


# ================================================================== ttl (global, faked in the task)
@test("TTL-01 / VAR-07 / VAR-08", "ttl", "ttl01_default_24h")
def ttl01_default_24h(ctx):
    _fake_ttl(_ABSENT)
    u, o = _dummy("ttl01u"), _dummy("ttl01o")
    try:
        _write(u._metadata_key(), _future(3, 10), time.time() - (DAY - 60))
        _write(o._metadata_key(), _future(3, 10), time.time() - (DAY + 60))
        ru, ro = _ask(u), _ask(o)
        dag_arg = _tt(u.run_calendar, cache_ttl_seconds=3600)
        src = (CustomCalendarTimetable._ttl_seconds(TTL_VAR, None, calendar_plugin._DEFAULT_CACHE_TTL_SECONDS),
               CustomCalendarTimetable._ttl_seconds(TTL_VAR, dag_arg.cache_ttl_seconds, 0))
    finally:
        _drop(u); _drop(o)
    ok = ru["path"] == ["VARIABLE"] and "DB" in ro["path"] and src == (DAY, 3600)
    return R("PASS" if ok else "FAIL", "no Variable -> 24 h: 23h59m used, 24h01m refreshed; DAG argument wins",
             [("cache 23h59m", _fmt(ru)), ("cache 24h01m", _fmt(ro)), ("TTL default / DAG arg", f"{src}")])


@test("TTL-02", "ttl", "ttl02_variable_used")
def ttl02_variable_used(ctx):
    _fake_ttl("120")
    u, o = _dummy("ttl02u"), _dummy("ttl02o")
    try:
        _write(u._metadata_key(), _future(3, 10), time.time() - 90)
        _write(o._metadata_key(), _future(3, 10), time.time() - 150)
        ru, ro = _ask(u), _ask(o)
    finally:
        _fake_ttl(_ABSENT)
        _drop(u); _drop(o)
    ok = ru["path"] == ["VARIABLE"] and "DB" in ro["path"]
    return R("PASS" if ok else "FAIL", "global Variable = 120 s: 90 s cache used, 150 s refreshed",
             [("cache 90 s", _fmt(ru)), ("cache 150 s", _fmt(ro))])


@test("TTL-03", "ttl", "ttl03_change_in_memory")
def ttl03_change_in_memory(ctx):
    c = _dummy("ttl03")
    try:
        _write(c._metadata_key(), _future(3, 10), time.time() - 300)
        r1 = _ask(c)
        _fake_ttl("120")
        r2 = _ask(c)
    finally:
        _fake_ttl(_ABSENT)
        _drop(c)
    risk = r2["path"] == ["MEMORY"]
    return R("RISK" if risk else "PASS", "code predicts: lowered global TTL not applied to dates in memory",
             [("24 h: fill memory", _fmt(r1)), ("global lowered to 120 s", _fmt(r2))],
             "memory keeps the old expiry (NTT: next phase)" if risk else "memory re-checked")


@test("TTL-04 / RT-02", "ttl", "ttl04_invalid_value")
def ttl04_invalid_value(ctx):
    steps, escaped, no_run = [], [], []
    try:
        for i, bad in enumerate(["abc", "0", "-5", ""], 1):
            tt = _dummy(f"ttl04_{i}")
            _write(tt._metadata_key(), _future(2, 3), time.time() - 60)
            _fake_ttl(bad)
            r = _ask(tt)
            steps.append((f"{TTL_VAR} = {bad!r}", _fmt(r)))
            if r["err"]:
                escaped.append(repr(bad))
            elif r["next"] is None:
                no_run.append(repr(bad))
            _drop(tt)
    finally:
        _fake_ttl(_ABSENT)
    status = "FAIL" if escaped else ("RISK" if no_run else "PASS")
    return R(status, "no exception; ideally the invalid value is ignored and 24 h used", steps,
             f"escaped {escaped}" if escaped else
             (f"no crash, but NO RUN for {', '.join(no_run)} although the cache is fresh: every calendar DAG "
              f"would stop while the value is invalid" if no_run else "ignored"))


# ================================================================== db
@test("DB-01", "db", "db01_preconditions")
def db01_preconditions(ctx):
    rows, err = _function(RUN_CALENDAR, None)
    st, e2 = _query(f"SELECT status FROM {CALENDAR_SCHEMA}.calendar WHERE calendar_name = %s", (RUN_CALENDAR,))
    ok = rows is not None and len(rows) > 0 and st and st[0][0] == "A"
    return R("PASS" if ok else "FAIL", "connection works, GET_RUN_DATES returns dates, calendar active",
             [("GET_RUN_DATES", err or f"{len(rows)} dates"), ("status", e2 or (st and st[0][0]))])


@test("DB-02", "db", "db02_fetch_when_missing")
def db02_fetch_when_missing(ctx):
    tt = _tt(RUN_CALENDAR)
    _drop(tt)
    r1, r2 = _ask(tt), _ask(tt)
    ok = "DB" in r1["path"] and r2["path"] == ["MEMORY"] and r1["next"] == r2["next"]
    return R("PASS" if ok else "FAIL", "no memory, no Variable: GET_RUN_DATES; 2nd ask from memory",
             [("ask 1", _fmt(r1)), ("ask 2", _fmt(r2))])


@test("DB-03", "db", "db03_result_saved")
def db03_result_saved(ctx):
    tt = _tt(RUN_CALENDAR)
    _make_real_fresh(tt)
    rec = _var_json(tt._metadata_key())
    fn, err = _function(RUN_CALENDAR, None)
    cached = [date.fromisoformat(x) for x in rec["dates"]] if rec else []
    ok = rec is not None and fn is not None and set(fn) == set(cached)
    return R("PASS" if ok else "FAIL", "Variable holds exactly the dates GET_RUN_DATES returns",
             [("Variable", f"{len(cached)} dates"), ("GET_RUN_DATES", err or f"{len(fn)} dates")])


@test("DB-04", "db", "db04_read_by_other_pod")
def db04_read_by_other_pod(ctx):
    tt = _tt(RUN_CALENDAR)
    r = _ask(tt)
    ok = r["path"] == ["VARIABLE"] and r["db_calls"] == 0
    return R("PASS" if ok else "FAIL", "a new pod reads the saved Variable, no second DB call", [("ask", _fmt(r))])


@test("DB-05", "db", "db05_exclude_applied")
def db05_exclude_applied(ctx):
    run, e1 = _function(RUN_CALENDAR, None)
    both, e2 = _function(RUN_CALENDAR, EXCLUDE_CALENDAR)
    excl = _table_dates(EXCLUDE_CALENDAR) or []
    if run is None or both is None:
        return R("FAIL", "-", [("errors", f"{e1} {e2}")])
    want = set(run) - set(excl)
    ok = set(both) == want
    return R("PASS" if ok else "FAIL", "run + exclude = run dates minus the exclude calendar's dates",
             [("run only", f"{len(run)} dates"), ("run + exclude", f"{len(both)} dates"),
              ("removed", f"{len(set(run) - set(both))} dates: {sorted(set(run) - set(both))[:6]}")])


# ================================================================== function + audit
@test("FN-01", "function", "fn01_only_future_dates")
def fn01_only_future_dates(ctx):
    fn, err = _function(RUN_CALENDAR, None)
    table = _table_dates(RUN_CALENDAR) or []
    utc_today = _now_utc().date()
    past_in_table = [d for d in table if d < utc_today]
    ok = fn is not None and all(d >= utc_today for d in fn)
    return R("PASS" if ok else "INFO", "GET_RUN_DATES returns only today and later (UTC)",
             [("table", f"{len(table)} dates, {len(past_in_table)} in the past"),
              ("function", err or f"{len(fn)} dates, first {min(fn) if fn else '-'}")],
             "by design; a calendar that runs out gives no run (see RAM-09 / VAR-15)")


@test("FN-02", "function", "fn02_db_today")
def fn02_db_today(ctx):
    rows, err = _query("SELECT CURRENT_DATE, current_setting('TimeZone')")
    utc_today = _now_utc().date()
    ok = rows and rows[0][0] == utc_today
    return R("PASS" if ok else "RISK", "the DB's CURRENT_DATE equals the UTC date",
             [("DB", err or f"CURRENT_DATE {rows[0][0]}, TimeZone {rows[0][1]}"), ("UTC today", str(utc_today))])


@test("FN-03 / RT-13 / RT-17", "function", "fn03_unknown_inactive")
def fn03_unknown_inactive(ctx):
    steps = []
    _, unknown_err = _function(f"{DUMMY_PREFIX}_unknown_cal", None)
    rows, _e = _function(f"{DUMMY_PREFIX}_unknown_cal", None)
    steps.append(("unknown calendar", unknown_err or f"{len(rows)} rows, no error"))
    inactive = past = "skipped (not set)"
    if INACTIVE_CALENDAR.strip():
        r2, e = _function(INACTIVE_CALENDAR.strip(), None)
        inactive = e or f"{len(r2)} rows, no error"
    steps.append(("inactive calendar", inactive))
    if PAST_ONLY_CALENDAR.strip():
        r3, e = _function(PAST_ONLY_CALENDAR.strip(), None)
        past = e or f"{len(r3)} rows, no error"
    steps.append(("active, only past dates", past))
    tt = _dummy("fn03_plugin")
    r = _ask(tt)
    _drop(tt)
    steps.append(("plugin with unknown calendar", _fmt(r)))
    clear = unknown_err is not None and "P1001" in unknown_err
    return R("PASS" if clear and not r["err"] else "RISK",
             "unknown / inactive: clear error (SQLSTATE P1001); plugin logs it, no run, no crash", steps,
             "clear functional error" if clear else "no clear error from GET_RUN_DATES")


@test("FN-04 / RT-14", "function", "fn04_exclude_misspelt")
def fn04_exclude_misspelt(ctx):
    good, e1 = _function(RUN_CALENDAR, None)
    bad, e2 = _function(RUN_CALENDAR, EXCLUDE_CALENDAR[:-1] or "zz")
    silent = e2 is None and bad is not None and good is not None and len(bad) == len(good)
    return R("RISK" if silent else "PASS", "misspelt exclude calendar gives an error or warning",
             [("run only", e1 or f"{len(good)} dates"),
              (f"exclude {EXCLUDE_CALENDAR[:-1]!r}", e2 or f"{len(bad)} dates, no error")],
             "still silently ignored: DAG would run on the excluded days" if silent else "reported")


@test("FN-05", "function", "fn05_blank_vs_null_exclude")
def fn05_blank_vs_null_exclude(ctx):
    a, e1 = _function(RUN_CALENDAR, None)
    b, e2 = _function(RUN_CALENDAR, "")
    ok = a is not None and b is not None and a == b
    return R("PASS" if ok else "RISK", "exclude '' and NULL return the same dates",
             [("NULL", e1 or f"{len(a)} dates"), ("''", e2 or f"{len(b)} dates")])


@test("FN-06", "function", "fn06_schema_checks")
def fn06_schema_checks(ctx):
    idx, _ = _query("SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = %s AND tablename = 'calendar'",
                    (CALENDAR_SCHEMA,))
    cols, _ = _query("SELECT table_name, column_name, character_maximum_length FROM information_schema.columns "
                     "WHERE table_schema = %s AND column_name IN ('calendar_name', 'resource_name', 'action')",
                     (CALENDAR_SCHEMA,))
    fn, _ = _query("SELECT p.proname, p.prosecdef, p.proconfig FROM pg_proc p JOIN pg_namespace n "
                   "ON n.oid = p.pronamespace WHERE n.nspname = %s AND p.proname = 'get_run_dates'", (CALENDAR_SCHEMA,))
    unique = any("UNIQUE" in (r[1] or "").upper() and "calendar_name" in (r[1] or "") for r in (idx or []))
    return R("PASS" if unique else "RISK", "calendar names unique; column lengths; function security settings",
             [("indexes", "; ".join(r[0] for r in (idx or [])) or "-"),
              ("columns", "; ".join(f"{r[0]}.{r[1]}={r[2]}" for r in (cols or [])) or "-"),
              ("get_run_dates", "; ".join(f"security definer={r[1]} config={r[2]}" for r in (fn or [])) or "-")],
             "unique index on calendar_name" if unique else "no unique index on calendar_name found")


@test("AUD-01", "function", "aud01_insert_privilege")
def aud01_insert_privilege(ctx):
    rows, err = _query(f"SELECT current_user, has_table_privilege(current_user, '{CALENDAR_SCHEMA}.audit_log', 'INSERT'), "
                       f"(SELECT rolsuper FROM pg_roles WHERE rolname = current_user)")
    if err:
        return R("FAIL", "-", [("query", err)])
    user, can_insert, superuser = rows[0]
    admin = superuser or "admin" in str(user).lower()
    return R("RISK" if admin else ("PASS" if can_insert else "FAIL"),
             "the calendar_db user can INSERT into audit_log, ideally with least privilege",
             [("user", str(user)), ("INSERT on audit_log", str(can_insert)), ("superuser", str(superuser))],
             "admin account used by the plugin: least-privilege user recommended" if admin else "")


@test("AUD-02 / AUD-03 / AUD-04 / AUD-06 / RT-09 / RT-10 / RT-11", "function", "aud02_audit_rows")
def aud02_audit_rows(ctx):
    since = _now_utc() - timedelta(seconds=5)
    real = _tt(RUN_CALENDAR, EXCLUDE_CALENDAR)
    _drop(real)
    r1 = _ask(real)
    dummy = _dummy("aud02")
    r2 = _ask(dummy)
    _drop(dummy)
    time.sleep(1)
    real_name = f"{RUN_CALENDAR}-{EXCLUDE_CALENDAR}"
    rows = _audit_rows([real_name, dummy.run_calendar, f"{RUN_CALENDAR}|{EXCLUDE_CALENDAR}"], since)
    steps = [("1 real run+exclude, fresh fetch", _fmt(r1)), ("2 dummy (not in DB)", _fmt(r2))]
    steps += [("   audit row", f"type={r[0]!r} name={r[1]!r} action={r[2]!r} by={r[3]!r}") for r in rows]
    per = {n: [r for r in rows if r[1] in (n, n.replace("-", "|"))] for n in (real_name, dummy.run_calendar)}
    one_each = all(len(v) == 1 for v in per.values())
    types_ok = bool(rows) and all(r[0] == f"airflow-plugin-{AIRFLOW_DEPLOYMENT}" for r in rows)
    acts = [str(r[2]) for r in rows]
    informative = any(a.startswith("dates_fetched:") for a in acts) and \
        any(("record_count=0" in a) or ("not found" in a.lower()) for a in acts)
    status = "PASS" if one_each and types_ok and informative else "RISK"
    return R(status, "1 audit row per DB fetch (success AND empty / unknown), resource_type airflow-plugin-<env>, "
                     "informative action", steps,
             f"rows per fetch {[(k, len(v)) for k, v in per.items()]} (2 = GET_RUN_DATES still inserts too); "
             f"resource_name separator {'|' if any('|' in r[1] for r in rows) else '-'}; "
             f"performed_by {sorted({r[3] for r in rows})}")


@test("AUD-05", "function", "aud05_variable_hit_no_row")
def aud05_variable_hit_no_row(ctx):
    tt = _tt(RUN_CALENDAR)
    _make_real_fresh(tt)
    since = _now_utc()
    r = _ask(tt)
    time.sleep(1)
    rows = _audit_rows([RUN_CALENDAR], since)
    ok = r["path"] == ["VARIABLE"] and not rows
    return R("PASS" if ok else "FAIL", "a Variable hit makes no DB call and writes no audit row",
             [("ask", _fmt(r)), ("new audit rows", str(len(rows)))])


@test("RT-12", "function", "rt12_audit_insert_failure")
def rt12_audit_insert_failure(ctx):
    if not TEST_SCHEMA.strip():
        return R("SKIPPED", "-", [], "TEST_SCHEMA not set (never revoke grants on the real schema)")
    tt = _tt(RUN_CALENDAR, calendar_schema=TEST_SCHEMA.strip())
    _drop(tt)
    r = _ask(tt)
    _drop(tt)
    ok = r["next"] is not None and "AUDIT-FAILED" in r["path"]
    return R("PASS" if ok else "FAIL", "failed audit insert: dates still returned, warning logged", [("ask", _fmt(r))])


# ================================================================== backoff
@test("BO-01", "backoff", "bo01_blocks_repeat_calls")
def bo01_blocks_repeat_calls(ctx):
    tt = _dummy("bo01")
    try:
        r1 = _ask(tt)
        later = [_ask(tt) for _ in range(10)]
    finally:
        _drop(tt)
    blocked = all("BACKOFF" in r["path"] and r["db_calls"] == 0 for r in later)
    return R("PASS" if r1["db_calls"] == 1 and blocked else "FAIL",
             "after one empty / failed result, the next 10 asks skip the DB",
             [("ask 1", _fmt(r1)), ("asks 2-11", f"{sum(r['db_calls'] for r in later)} DB calls, "
                                                 f"all back-off: {blocked}")],
             "note: one WARNING per ask (log noise)")


@test("BO-02 / RT-03", "backoff", "bo02_progressive_backoff")
def bo02_progressive_backoff(ctx):
    tt = _dummy("bo02")
    delays = []
    try:
        _ask(tt)
        delays.append(_backoff(tt)[1] // 60)
        for _ in range(5):
            _expire_backoff(tt)
            _ask(tt)
            delays.append(_backoff(tt)[1] // 60)
    finally:
        _drop(tt)
    ok = delays == [5, 10, 20, 40, 60, 60]
    return R("PASS" if ok else "FAIL", "back-off 5, 10, 20, 40, 60, 60 minutes", [("delays", str(delays))])


@test("BO-03", "backoff", "bo03_lost_on_restart")
def bo03_lost_on_restart(ctx):
    tt = _dummy("bo03")
    try:
        _ask(tt)
        had = _backoff(tt) is not None
        _new_process()
        _prepare()
        r = _ask(tt)
    finally:
        _drop(tt)
    ok = had and "BACKOFF" not in r["path"] and r["db_calls"] == 1
    return R("PASS" if ok else "FAIL", "back-off kept only in memory: a restarted process asks the DB again",
             [("back-off set", str(had)), ("after restart", _fmt(r))], "by design (per process)")


@test("BO-04 / RT-05", "backoff", "bo04_ignores_valid_variable")
def bo04_ignores_valid_variable(ctx):
    tt = _dummy("bo04")
    try:
        _ask(tt)
        _write(tt._metadata_key(), _future(3, 10), time.time() - 30)
        r2 = _ask(tt)
        _expire_backoff(tt)
        r3 = _ask(tt)
    finally:
        _drop(tt)
    risk = r2["next"] is None and "BACKOFF" in r2["path"]
    return R("RISK" if risk else "PASS", "code predicts: valid Variable ignored while the back-off is active",
             [("valid Variable, back-off active", _fmt(r2)), ("back-off passed", _fmt(r3))],
             "not fixed (impact smaller: first step 5 min)" if risk else "Variable used")


@test("BO-05 / RT-04", "backoff", "bo05_backoff_validation")
def bo05_backoff_validation(ctx):
    cases = [([15], True), ((5, 10, 20, 40, 60), True), ([], False), ([0], False), ([10, 5], False),
             ([5, 5], False), ([True], False), ("abc", False), ([-5], False)]
    steps, wrong = [], []
    for value, should in cases:
        try:
            CustomCalendarTimetable(run_calendar=f"{DUMMY_PREFIX}_bo05", empty_result_backoff_minutes=value)
            got, ok = "accepted", should
        except ValueError as exc:
            got, ok = f"ValueError", not should
        steps.append((repr(value), got))
        if not ok:
            wrong.append(repr(value))
    single = _dummy("bo05", empty_result_backoff_minutes=[15])
    try:
        _ask(single)
        a = _backoff(single)
        _expire_backoff(single)
        _ask(single)
        b = _backoff(single)
    finally:
        _drop(single)
    fixed = a and b and a[1] == b[1] == 900
    steps.append(("[15] twice", f"{a and a[1] // 60} then {b and b[1] // 60} min"))
    return R("PASS" if not wrong and fixed else "FAIL", "[15] = fixed 15 min; invalid lists rejected", steps,
             f"wrong: {wrong}" if wrong else "")


# ================================================================== end to end (several pods)
@test("FT-01", "e2e", "ft01_start_clean")
def ft01_start_clean(ctx):
    tt = _tt(RUN_CALENDAR)
    _drop(tt)
    start = _now_utc()
    _push(ctx, "start", start.isoformat())
    gone = _var(tt._metadata_key()) is None
    return R("PASS" if gone else "FAIL", "empty memory and no Variable for the calendar", [("Variable", "deleted" if gone else "still there")])


@test("FT-02", "e2e", "ft02_db_then_memory")
def ft02_db_then_memory(ctx):
    tt = _tt(RUN_CALENDAR)
    r1, r2 = _ask(tt), _ask(tt)
    _push(ctx, "times", {"db": r1["ms"], "memory": r2["ms"]})
    ok = "DB" in r1["path"] and r2["path"] == ["MEMORY"]
    return R("PASS" if ok else "FAIL", "DB fetch writes the Variable; 2nd ask from memory",
             [("ask 1", _fmt(r1)), ("ask 2", _fmt(r2))])


@test("FT-03", "e2e", "ft03_variable_new_pod")
def ft03_variable_new_pod(ctx):
    tt = _tt(RUN_CALENDAR)
    r = _ask(tt)
    _push(ctx, "times", {"variable": r["ms"]})
    ok = r["path"] == ["VARIABLE"]
    return R("PASS" if ok else "FAIL", "a new pod reads the Variable, no DB call", [("ask", _fmt(r))])


@test("FT-04", "e2e", "ft04_audit_matches")
def ft04_audit_matches(ctx):
    start = datetime.fromisoformat(_pull(ctx, "ft01_start_clean", "start") or _now_utc().isoformat())
    rows = _audit_rows([RUN_CALENDAR], start)
    t2 = _pull(ctx, "ft02_db_then_memory", "times") or {}
    t3 = _pull(ctx, "ft03_variable_new_pod", "times") or {}
    plugin_rows = [r for r in rows if str(r[0]).startswith("airflow-plugin")]
    ok = len(plugin_rows) == 1
    return R("PASS" if ok else "RISK", "exactly 1 audit row for the whole flow (1 DB fetch)",
             [("audit rows since FT-01", f"{len(rows)} ({[str(r[2]) for r in rows]})"),
              ("times", f"DB {t2.get('db')} ms, Variable {t3.get('variable')} ms, memory {t2.get('memory')} ms")],
             "other processes may also have fetched this calendar if the count is higher")


# ================================================================== ntt-only
@test("RT-01", "ntt", "rt01_errors_contained")
def rt01_errors_contained(ctx):
    steps, escaped, cases = [], [], []
    cases.append(("calendar not in the DB", _dummy("rt01a"), None))
    cases.append(("no cache + missing connection", _dummy("rt01b", postgres_conn_id=BAD_CONN_ID), None))
    bad = _dummy("rt01c")
    _write(bad._metadata_key(), _future(2, 3), time.time() - 60)
    cases.append(("invalid global TTL 'abc'", bad, "abc"))
    try:
        for label, tt, ttl in cases:
            _fake_ttl(_ABSENT if ttl is None else ttl)
            r = _ask(tt)
            steps.append((label, _fmt(r)))
            if r["err"]:
                escaped.append(label)
    finally:
        _fake_ttl(_ABSENT)
        for _, tt, _ in cases:
            _drop(tt)
    return R("FAIL" if escaped else "PASS", "no exception leaves next_dagrun_info; each case gives 'no run' + log",
             steps, f"escaped: {escaped}" if escaped else
             "contained. Still by hand: existing DAG + emptied calendar, watch the scheduler")


@test("RT-15", "ntt", "rt15_pipe_key_and_old_keys")
def rt15_pipe_key_and_old_keys(ctx):
    tt = _tt(RUN_CALENDAR, EXCLUDE_CALENDAR)
    r = _ask(tt)
    old = f"cached_dates_for_{RUN_CALENDAR}_{EXCLUDE_CALENDAR}"
    new_there, old_there = _var(tt._metadata_key()) is not None, _var(old) is not None
    return R("PASS" if new_there else "FAIL", "new key cached_dates_for|<run>|<exclude> in use; old '_' keys removed",
             [("ask", _fmt(r)), ("new key", f"{tt._metadata_key()} exists {new_there}"),
              ("old key", f"{old} exists {old_there}")],
             "OLD '_' key still present: delete the old cached_dates_for_% Variables" if old_there else "")


# ================================================================== task wrapper + summary
def _run(test_task, **context):
    task_id, ids, group, fn = next(t for t in TESTS if t[0] == test_task)
    _new_process()
    try:
        res = fn(context)
    except Exception as exc:
        res = R("FAIL", "-", [], f"test error: {type(exc).__name__}: {exc}")
    status = res["status"]
    out = log.error if status == "FAIL" else log.warning
    out(BAR)
    out(f"██  {ids:<28} {task_id:<34} {status}")
    out(f"██  expected : {res['expected']}")
    for label, text in res["steps"]:
        out(f"██  {label:<34} {text}")
    if res["detail"]:
        out(f"██  result   : {res['detail']}")
    out(BAR)
    context["ti"].xcom_push(key="result", value={"ids": ids, "group": group, "task": task_id,
                                                 "status": status, "detail": res["detail"]})
    if status == "FAIL":
        raise RuntimeError(f"{ids}: {res['detail'] or res['expected']}")


def summary(**context):
    ti = context["ti"]
    rows = []
    for task_id, ids, group, _ in TESTS:
        rows.append(ti.xcom_pull(task_ids=task_id, key="result") or
                    {"ids": ids, "group": group, "task": task_id, "status": "NO RESULT", "detail": "did not report"})
    lines = [f"  {'GROUP':<9} {'TEST':<28} {'RESULT':<10} DETAIL"]
    for r in rows:
        lines.append(f"  {r['group']:<9} {r['ids']:<28} {r['status']:<10} {r['detail']}")
    log.info("[CAL-SUITE] SUMMARY\n" + "\n".join(lines))
    bad = [r for r in rows if r["status"] in ("FAIL", "NO RESULT")]
    out = log.error if bad else log.warning
    out(BAR)
    out(f"██  >>> CALENDAR PLUGIN FULL SUITE <<<   {len(rows)} tests   " + "   ".join(
        f"{s} {sum(1 for r in rows if r['status'] == s)}"
        for s in ("PASS", "RISK", "INFO", "FAIL", "SKIPPED", "NO RESULT") if any(r["status"] == s for r in rows)))
    for g in dict.fromkeys(r["group"] for r in rows):
        grp = [r for r in rows if r["group"] == g]
        out(f"██  {g:<9} " + "  ".join(f"{r['ids'].split(' ')[0]}={r['status']}" for r in grp))
    for r in rows:
        if r["status"] not in ("PASS",):
            out(f"██  {r['status']:<9} {r['ids']:<28} {r['detail']}")
    out(BAR)


TESTS.sort(key=lambda t: 0 if t[0] == "rt00_plugin_constructs" else 1)   # run first

with DAG(
    dag_id=DAG_ID,
    schedule="@once",
    start_date=START_DATE,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["calendar-test", "full-suite"],
    doc_md=__doc__,
    default_args={"retries": 0},
) as dag:
    previous = None
    for group in dict.fromkeys(g for _, _, g, _ in TESTS):
        with TaskGroup(group_id=group, prefix_group_id=False):
            for task_id, ids, g, fn in TESTS:
                if g != group:
                    continue
                t = PythonOperator(task_id=task_id, python_callable=_run,
                                   op_kwargs={"test_task": task_id}, trigger_rule="all_done")
                if previous is not None:
                    previous >> t
                previous = t
    final = PythonOperator(task_id="summary", python_callable=summary, trigger_rule="all_done")
    previous >> final


if __name__ == "__main__":
    dag.test()
