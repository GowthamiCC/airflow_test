"""
CALENDAR CACHE CHECK  -  you change the cache or the calendar data, this DAG shows what the plugin did

DAG name to search:  calendar_cache_check
  * runs once automatically after deploy, click "Trigger" to run it again after every change
  * results: task "check_cache" -> Logs
  * no credentials needed: the plugin uses its own connection (calendar_db), like your real DAGs
  * nothing is forced or faked: the plugin is called exactly like the scheduler calls it

For every calendar combination in CALENDARS it logs
  BEFORE   the cache Variable as you left it: exists? valid? cached at, age, TTL, fresh or expired
  CALL     the plugin's next_dagrun_info(), and which path it took, from the plugin's own log lines:
             VARIABLE  "Cache refreshed from variable"   (read the cache)
             DB        "Invoking GET_RUN_DATES"          (went to the database)
             INVALID   "Ignoring invalid metadata cache" (cache rejected)
  AFTER    the cache Variable again: refreshed (new cached at) or unchanged
  DB NOW   whether the cached dates match what GET_RUN_DATES returns right now
  RESULT   OK if the plugin did what it should for the BEFORE state, CHECK if not

Each run is a new pod, so the plugin's RAM cache starts empty: the BEFORE state of the Variable
decides what the plugin does.

-------------------------------------------------------------------------------------------
HOW TO TEST  (Admin -> Variables, key cached_dates_for_<run>[_<exclude>], value is JSON:
              {"version": 2, "fetched_at": <epoch seconds>, "dates": ["2026-12-24", ...]})
The log of every run prints ready-to-paste fetched_at values for "25 hours ago" and "tomorrow".

  What you change before the run                   Expected path      Expected after the run
  1  nothing (cache fresh)                          VARIABLE           cached at unchanged
  2  fetched_at -> 25 hours ago (cache stale)       VARIABLE -> DB     cached at = now
  3  delete the Variable                            DB                 Variable created again
  4  a date in the calendar table (cache fresh)     VARIABLE           next run still old, DB NOW = STALE
     ... then make the cache stale (step 2)         VARIABLE -> DB     change picked up, DB NOW = IN SYNC
  5  "dates" -> a made-up date, fetched_at = now    VARIABLE           next run = your made-up date
  6  fetched_at -> tomorrow                         INVALID -> DB      cached at = now
  7  "version" -> 1                                 INVALID -> DB      cached at = now
  8  value -> not JSON (e.g. abc)                   INVALID -> DB      cached at = now
  9  Variable calendar_cache_ttl_seconds -> 60,     VARIABLE -> DB     (test environment only:
     wait 1 minute                                                     changes every calendar DAG)
-------------------------------------------------------------------------------------------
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

# ====================== FILL IN YOUR CALENDARS HERE ======================
# One entry per line:
#   "run_calendar"                          -> run calendar only
#   ("run_calendar", "exclude_calendar")    -> run calendar + exclude calendar
CALENDARS = [
    # "run_calendar_1",
    # ("run_calendar_1", "exclude_calendar_1"),
]
# =========================================================================

DAG_ID = "calendar_cache_check"
START_DATE = datetime(2026, 12, 1, tzinfo=timezone.utc)
log = logging.getLogger("airflow.task")
BAR = "█" * 100
TTL_VARIABLE = "calendar_cache_ttl_seconds"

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
        raise ValueError("CALENDARS is empty - add at least one entry at the top of the file")
    return out


def _use_task_safe_airflow_access(module):
    """Inside a task Airflow 3 blocks airflow.models.Variable.set ("Session must be set before!").
    For THIS test process only, point the plugin module at the task-safe airflow.sdk versions, so the
    plugin can save its cache from inside a task the same way it does in the scheduler."""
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


def _var_get(key):
    from airflow.sdk import Variable as SdkVariable
    try:
        return SdkVariable.get(key, default=None)
    except Exception:
        return None


def _ttl(tt):
    default = int(getattr(calendar_plugin, "_DEFAULT_CACHE_TTL_SECONDS", 86400))
    if tt.cache_ttl_seconds is not None:
        return int(tt.cache_ttl_seconds), "cache_ttl_seconds argument"
    raw = _var_get(TTL_VARIABLE)
    if raw is None:
        return default, "default 24 h"
    try:
        v = int(raw)
        return (v, f"Variable {TTL_VARIABLE}") if v > 0 else (None, f"Variable {TTL_VARIABLE} INVALID {raw!r}")
    except (TypeError, ValueError):
        return None, f"Variable {TTL_VARIABLE} INVALID {raw!r}"


def _cache_state(key, ttl):
    """Read the cache Variable the way the plugin judges it."""
    raw = _var_get(key)
    st = {"exists": raw is not None, "raw": raw}
    if raw is None:
        st["state"] = "MISSING"
        return st
    try:
        rec = json.loads(raw)
        if rec.get("version") != getattr(calendar_plugin, "_CACHE_FORMAT_VERSION", 2):
            st["state"] = f"INVALID (version {rec.get('version')!r})"
            return st
        fetched = float(rec["fetched_at"])
        st["fetched_at"] = fetched
        if fetched > time.time():
            st["state"] = "INVALID (fetched_at in the future)"
            return st
        st["dates"] = [date.fromisoformat(d) for d in rec["dates"]]
        st["age"] = time.time() - fetched
        st["state"] = "FRESH" if ttl and st["age"] < ttl else "EXPIRED"
    except Exception as exc:
        st["state"] = f"INVALID ({type(exc).__name__})"
    return st


class _Capture(logging.Handler):
    def __init__(self):
        super().__init__(logging.INFO)
        self.lines, self.thread = [], threading.get_ident()

    def emit(self, record):
        if record.thread == self.thread:
            self.lines.append(record.getMessage())


def _call(tt):
    """Exactly what the scheduler asks the plugin: the next run after now."""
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
    path = [name for mark, name in MARKS if mark in text] or (["RAM"] if nxt is not None else ["?"])
    return {"ms": ms, "next": nxt, "err": err, "path": path, "lines": cap.lines}


def _db_dates(tt):
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    rows = PostgresHook(postgres_conn_id=tt.postgres_conn_id).get_records(
        "SELECT * FROM CALENDAR.GET_RUN_DATES(%s::varchar, %s::varchar)", (tt.run_calendar, tt.exclude_calendar))
    return sorted({r[0] for r in rows})


def _ts(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def _age(seconds):
    seconds = int(seconds)
    h, rem = divmod(abs(seconds), 3600)
    m, s = divmod(rem, 60)
    return f"{'-' if seconds < 0 else ''}{h}h {m:02d}m {s:02d}s"


def _judge(before, res, after):
    """Was the plugin's path right for the BEFORE state?"""
    p, s = res["path"], before["state"]
    refreshed = after.get("fetched_at") is not None and after.get("fetched_at") != before.get("fetched_at")
    if "LOCK-BUSY" in p:
        return "CHECK", "another process held the refresh lock - run again"
    if "BACKOFF" in p:
        return "CHECK", "stopped by the 60-minute back-off (this calendar returned 0 rows recently in this pod)"
    if "0-ROWS" in p:
        return "CHECK", "GET_RUN_DATES returned 0 rows - the plugin raised an error and saved no cache"
    if s == "FRESH":
        ok = p == ["VARIABLE"] and not refreshed
        return ("OK", "cache was fresh: read the Variable, no DB call") if ok else \
               ("CHECK", "cache was fresh but the plugin did not just read it")
    if s == "EXPIRED":
        ok = "VARIABLE" in p and "DB" in p and refreshed
        return ("OK", "cache was expired: read it, saw it was too old, went to the DB, saved fresh dates") if ok else \
               ("CHECK", "cache was expired but the plugin did not refresh it from the DB")
    if s == "MISSING":
        ok = "DB" in p and after["exists"]
        return ("OK", "no cache: went to the DB and created the Variable") if ok else \
               ("CHECK", "no cache but the plugin did not fetch and save it")
    if s.startswith("INVALID"):
        ok = "INVALID" in p and "DB" in p and refreshed
        return ("OK", "cache was invalid: rejected it, went to the DB, saved a valid one") if ok else \
               ("CHECK", "cache was invalid but the plugin did not replace it")
    return "CHECK", "unexpected state"


# ------------------------------------------------------------------ the check
def check_cache(**context):
    entries = _entries()
    _use_task_safe_airflow_access(calendar_plugin)
    rows = []
    for run_cal, excl_cal in entries:
        tt = CustomCalendarTimetable(run_calendar=run_cal, exclude_calendar=excl_cal)
        key = tt._metadata_key()
        ttl, ttl_src = _ttl(tt)
        before = _cache_state(key, ttl)
        res = _call(tt)
        after = _cache_state(key, ttl)
        try:
            db = _db_dates(tt)
            if after.get("dates") is not None:
                diff_add = sorted(set(db) - set(after["dates"]))
                diff_rem = sorted(set(after["dates"]) - set(db))
                db_now = "IN SYNC" if not diff_add and not diff_rem else \
                    f"STALE (DB has +{len(diff_add)} / -{len(diff_rem)} dates vs cache)"
            else:
                diff_add = diff_rem = []
                db_now = f"{len(db)} dates in DB, no valid cache to compare"
        except Exception as exc:
            diff_add = diff_rem = []
            db_now = f"could not read DB ({type(exc).__name__})"
        verdict, why = _judge(before, res, after)
        rows.append(dict(run=run_cal, excl=excl_cal or "-", before=before["state"], path=res["path"],
                         ms=res["ms"], next=res["next"], err=res["err"], after=after, db_now=db_now,
                         verdict=verdict, why=why,
                         refreshed=after.get("fetched_at") != before.get("fetched_at")))

        out = log.warning if verdict == "OK" else log.error
        out(BAR)
        out(f"██  {verdict:<6} run_calendar={run_cal}   exclude_calendar={excl_cal or '-'}")
        out(f"██     cache key  : {key}      TTL {str(ttl) + ' s' if ttl else '?'} ({ttl_src})")
        if before.get("fetched_at"):
            out(f"██     BEFORE     : {before['state']:<8} cached at {_ts(before['fetched_at'])}"
                + (f"   age {_age(before['age'])}" if "age" in before else ""))
        else:
            out(f"██     BEFORE     : {before['state']}")
        out(f"██     CALL       : path {' -> '.join(res['path'])}   {res['ms']:.0f} ms   "
            f"next run: {res['next'] or res['err'] or 'NONE'}")
        if after.get("fetched_at"):
            out(f"██     AFTER      : {after['state']:<8} cached at {_ts(after['fetched_at'])}   "
                f"{'REFRESHED' if rows[-1]['refreshed'] else 'unchanged'}")
        else:
            out(f"██     AFTER      : {after['state']}")
        out(f"██     DB NOW     : {db_now}")
        if diff_add:
            out(f"██       in DB, not in cache : {', '.join(map(str, diff_add[:10]))}{' ...' if len(diff_add) > 10 else ''}")
        if diff_rem:
            out(f"██       in cache, not in DB : {', '.join(map(str, diff_rem[:10]))}{' ...' if len(diff_rem) > 10 else ''}")
        out(f"██     RESULT     : {why}")
        out(BAR)
        log.info(f"[CACHE-CHECK] plugin log lines for {key}:\n  " + "\n  ".join(res["lines"] or ["(none)"]))

    # summary -------------------------------------------------------------------
    w = max(12, max(len(r["run"]) for r in rows))
    we = max(16, max(len(r["excl"]) for r in rows))
    lines = [f"  {'RUN CALENDAR':<{w}} {'EXCLUDE CALENDAR':<{we}} {'BEFORE':<10} {'PATH':<26} {'AFTER':<10} "
             f"{'NEXT RUN':<27} RESULT"]
    for r in rows:
        lines.append(f"  {r['run']:<{w}} {r['excl']:<{we}} {r['before'].split(' ')[0]:<10} {' -> '.join(r['path'])[:26]:<26} "
                     f"{('REFRESHED' if r['refreshed'] and r['after']['exists'] else r['after']['state'][:10]):<10} "
                     f"{str(r['next'] or ('ERROR' if r['err'] else 'NONE')):<27} {r['verdict']}")
    log.info("[CACHE-CHECK] SUMMARY\n" + "\n".join(lines))

    now = time.time()
    checks = [r for r in rows if r["verdict"] != "OK"]
    out = log.error if checks else log.warning
    out(BAR)
    out(f"██  >>> CALENDAR CACHE CHECK <<<   {len(rows)} combinations   OK {len(rows) - len(checks)}   "
        f"CHECK {len(checks)}")
    out(f"██  to make a cache STALE  : set \"fetched_at\": {now - 25 * 3600:.0f}   (25 hours ago)")
    out(f"██  to make a cache INVALID: set \"fetched_at\": {now + 24 * 3600:.0f}   (tomorrow)")
    out(f"██  then click Trigger on {DAG_ID} again")
    out(BAR)
    return {f"{r['run']}|{r['excl']}": r["verdict"] for r in rows}


with DAG(
    dag_id=DAG_ID,
    schedule="@once",                 # runs once on deploy; click Trigger after each change
    start_date=START_DATE,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["calendar-test", "cache-check"],
    doc_md=__doc__,
    default_args={"retries": 0},
) as dag:
    PythonOperator(task_id="check_cache", python_callable=check_cache)
