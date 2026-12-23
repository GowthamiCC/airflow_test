"""
CALENDAR CACHE INSPECT  -  read-only look at the plugin's cache, plugin code NOT changed

DAG name to search:  calendar_cache_inspect
  * runs once automatically after deploy, click "Trigger" to run it again
  * results: task "inspect_cache" -> Logs
  * it only READS: no cache is created, changed or deleted, the plugin is not called

For every calendar combination in CALENDARS it shows:
  cache key                 cached_dates_for_<run>[_<exclude>]
  cached at / age           when the dates were last fetched from the DB
  TTL in effect             cache_ttl_seconds -> Variable calendar_cache_ttl_seconds -> 24 h default
  expires in                when the next call will go to the DB again
  cached vs DB              IN SYNC, or STALE with the dates added / removed in the DB since
and, if the calendar DB has the pg_stat_statements extension, how many times GET_RUN_DATES ran.

Use it for these cases of the caching test strategy:
  A4  separate keys      put the same run calendar in twice, alone and with an exclude calendar
                         -> two different keys
  B3  real 24 h expiry   run now, note "cached at"; run again after 24 h + one real DAG run
                         -> "cached at" has changed
  B4  TTL from Variable  (test environment) set calendar_cache_ttl_seconds = 300
                         -> "TTL in effect" shows 300 s and "source: Variable"
  C3  DB call count      run before and after a load test -> difference in "GET_RUN_DATES calls"
  F1  change not seen    change a date in the calendar table, run this -> STALE (cache still old)
  F2  change seen        delete that cached_dates_for_... Variable, let a DAG fetch, run this -> IN SYNC
"""
from datetime import date, datetime, timezone
import json
import logging
import time

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

# ---- your calendar plugin: plugins/custom_calendar_timetable.py (not changed) ----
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

DAG_ID = "calendar_cache_inspect"
START_DATE = datetime(2026, 12, 1, tzinfo=timezone.utc)
log = logging.getLogger("airflow.task")
BAR = "█" * 100
TTL_VARIABLE = "calendar_cache_ttl_seconds"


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


def _var_get(key):
    from airflow.sdk import Variable as SdkVariable
    try:
        return SdkVariable.get(key, default=None)
    except Exception:
        return None


def _ttl_in_effect(tt):
    """Same order as the plugin: cache_ttl_seconds argument -> Variable -> default."""
    default = int(getattr(calendar_plugin, "_DEFAULT_CACHE_TTL_SECONDS", 86400))
    if tt.cache_ttl_seconds is not None:
        return int(tt.cache_ttl_seconds), "cache_ttl_seconds argument", None
    raw = _var_get(TTL_VARIABLE)
    if raw is None:
        return default, "default (_DEFAULT_CACHE_TTL_SECONDS)", None
    try:
        v = int(raw)
        if v <= 0 or isinstance(raw, bool):
            raise ValueError
        return v, f"Variable {TTL_VARIABLE}", None
    except (TypeError, ValueError):
        return None, f"Variable {TTL_VARIABLE}", (f"INVALID value {raw!r} - the plugin raises an error "
                                                  f"for every calendar DAG")


def _read_cache(key):
    raw = _var_get(key)
    if raw is None:
        return None, None
    try:
        rec = json.loads(raw)
        if rec.get("version") != getattr(calendar_plugin, "_CACHE_FORMAT_VERSION", 2):
            return None, f"INVALID (version {rec.get('version')!r}) - the plugin will ignore it"
        fetched = float(rec["fetched_at"])
        if fetched > time.time():
            return None, "INVALID (fetched_at in the future) - the plugin will ignore it"
        dates = [date.fromisoformat(d) for d in rec["dates"]]
        return {"fetched_at": fetched, "dates": dates}, None
    except Exception as exc:
        return None, f"INVALID ({type(exc).__name__}) - the plugin will ignore it"


def _db_dates(tt):
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    t0 = time.perf_counter()
    rows = PostgresHook(postgres_conn_id=tt.postgres_conn_id).get_records(
        "SELECT * FROM CALENDAR.GET_RUN_DATES(%s::varchar, %s::varchar)", (tt.run_calendar, tt.exclude_calendar))
    return sorted({r[0] for r in rows}), (time.perf_counter() - t0) * 1000


def _pg_stat_calls(conn_id):
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    try:
        rows = PostgresHook(postgres_conn_id=conn_id).get_records(
            "SELECT COALESCE(SUM(calls), 0), COALESCE(AVG(mean_exec_time), 0) FROM pg_stat_statements "
            "WHERE query ILIKE '%%get_run_dates%%'")
        return int(rows[0][0]), float(rows[0][1]), None
    except Exception as exc:
        return None, None, f"pg_stat_statements not available ({type(exc).__name__})"


def _age(seconds):
    seconds = int(seconds)
    sign = "-" if seconds < 0 else ""
    seconds = abs(seconds)
    h, rem = divmod(seconds, 3600)
    m, s = divmod(rem, 60)
    return f"{sign}{h}h {m:02d}m {s:02d}s"


def inspect_cache(**context):
    entries = _entries()
    now = time.time()
    rows = []
    for run_cal, excl_cal in entries:
        tt = CustomCalendarTimetable(run_calendar=run_cal, exclude_calendar=excl_cal)
        key = tt._metadata_key()
        ttl, ttl_src, ttl_err = _ttl_in_effect(tt)
        cache, cache_err = _read_cache(key)
        try:
            db, db_ms = _db_dates(tt)
            db_err = None
        except Exception as exc:
            db, db_ms, db_err = None, 0, f"{type(exc).__name__}: {exc}"
        r = {"run": run_cal, "excl": excl_cal or "-", "key": key, "ttl": ttl, "ttl_src": ttl_src,
             "ttl_err": ttl_err, "cache": cache, "cache_err": cache_err, "db": db, "db_ms": db_ms, "db_err": db_err}
        if cache:
            r["age"] = now - cache["fetched_at"]
            r["expires_in"] = (cache["fetched_at"] + ttl - now) if ttl else None
            r["fresh"] = r["expires_in"] is not None and r["expires_in"] > 0
        if cache and db is not None:
            added = sorted(set(db) - set(cache["dates"]))
            removed = sorted(set(cache["dates"]) - set(db))
            r["added"], r["removed"] = added, removed
            r["sync"] = "IN SYNC" if not added and not removed else f"STALE (+{len(added)} / -{len(removed)} dates)"
        elif db is not None and not db:
            r["sync"] = "NO DATES IN DB"
        elif cache_err:
            r["sync"] = cache_err
        elif not cache:
            r["sync"] = "NO CACHE YET"
        else:
            r["sync"] = "DB ERROR"
        rows.append(r)

        stale = r["sync"].startswith(("STALE", "INVALID", "NO DATES", "DB ERROR")) or ttl_err
        out = log.error if stale else log.warning
        out(BAR)
        out(f"██  run_calendar={run_cal}   exclude_calendar={excl_cal or '-'}")
        out(f"██     cache key     : {key}   ({len(key)} characters{' - OVER 250, Variable.set fails' if len(key) > 250 else ''})")
        out(f"██     TTL in effect : {str(ttl) + ' s' if ttl else '?'}   source: {ttl_src}"
            + (f"   {ttl_err}" if ttl_err else ""))
        if cache:
            out(f"██     cached at     : {datetime.fromtimestamp(cache['fetched_at'], timezone.utc):%Y-%m-%d %H:%M:%S} UTC"
                f"   age {_age(r['age'])}   "
                + (f"expires in {_age(r['expires_in'])}" if r.get("fresh") else "EXPIRED - next call goes to the DB"))
            out(f"██     cached dates  : {len(cache['dates'])}   "
                f"{cache['dates'][0] if cache['dates'] else '-'} .. {cache['dates'][-1] if cache['dates'] else '-'}")
        else:
            out(f"██     cache         : {cache_err or 'no Variable yet (no DAG has fetched this combination)'}")
        if db is not None:
            out(f"██     DB dates      : {len(db)}   {db[0] if db else '-'} .. {db[-1] if db else '-'}   "
                f"({db_ms:.0f} ms)")
        else:
            out(f"██     DB            : {db_err}")
        out(f"██     cached vs DB  : {r['sync']}")
        if r.get("added"):
            out(f"██       in DB, not in cache: {', '.join(map(str, r['added'][:10]))}"
                + (" ..." if len(r["added"]) > 10 else ""))
        if r.get("removed"):
            out(f"██       in cache, not in DB: {', '.join(map(str, r['removed'][:10]))}"
                + (" ..." if len(r["removed"]) > 10 else ""))
        out(BAR)

    # summary -------------------------------------------------------------------
    w = max(12, max(len(r["run"]) for r in rows))
    we = max(16, max(len(r["excl"]) for r in rows))
    lines = [f"  {'RUN CALENDAR':<{w}} {'EXCLUDE CALENDAR':<{we}} {'CACHED AT (UTC)':<19} {'AGE':>12} "
             f"{'TTL':>7} {'EXPIRES IN':>12}  CACHED vs DB"]
    for r in rows:
        c = r["cache"]
        lines.append(
            f"  {r['run']:<{w}} {r['excl']:<{we}} "
            f"{(datetime.fromtimestamp(c['fetched_at'], timezone.utc).strftime('%Y-%m-%d %H:%M:%S') if c else '-'):<19} "
            f"{(_age(r['age']) if c else '-'):>12} {(str(r['ttl']) + 's' if r['ttl'] else '?'):>7} "
            f"{((_age(r['expires_in']) if r.get('fresh') else 'EXPIRED') if c else '-'):>12}  {r['sync']}")
    log.info("[CACHE-INSPECT] SUMMARY\n" + "\n".join(lines))

    calls, mean_ms, stat_err = _pg_stat_calls(CustomCalendarTimetable(run_calendar=entries[0][0]).postgres_conn_id)
    keys = {}
    for r in rows:
        keys.setdefault(r["run"], []).append(r["key"])
    log.warning(BAR)
    log.warning(f"██  >>> CALENDAR CACHE INSPECT <<<   {len(rows)} combinations   "
                f"in sync {sum(1 for r in rows if r['sync'] == 'IN SYNC')}   "
                f"stale {sum(1 for r in rows if r['sync'].startswith('STALE'))}   "
                f"no cache {sum(1 for r in rows if r['sync'] == 'NO CACHE YET')}")
    if calls is not None:
        log.warning(f"██  GET_RUN_DATES calls so far (pg_stat_statements): {calls}   avg {mean_ms:.1f} ms"
                    f"   -> run again after a test; the difference = DB calls made by that test")
    else:
        log.warning(f"██  DB call count: {stat_err}")
    for run_cal, ks in keys.items():
        if len(ks) > 1:
            log.warning(f"██  {run_cal}: {len(ks)} separate cache keys -> {' | '.join(ks)}")
    log.warning(BAR)
    return {"pg_stat_calls": calls, "combinations": len(rows)}


with DAG(
    dag_id=DAG_ID,
    schedule="@once",                 # runs once on deploy; click Trigger to run again
    start_date=START_DATE,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["calendar-test", "cache-inspect"],
    doc_md=__doc__,
    default_args={"retries": 0},
) as dag:
    PythonOperator(task_id="inspect_cache", python_callable=inspect_cache)
