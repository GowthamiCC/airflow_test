"""
Airflow DAG file - calendar load test (Airflow 3.0). Re-runnable at any time.
Self-contained: does NOT need calendar_load_test_common.py.

WHERE TO PUT YOUR CALENDARS
  In THIS file, in the section "FILL IN YOUR CALENDARS HERE" below. Deploy, then:
    * the test runs once automatically after deploy, and
    * click "Trigger" on <DAG_NAME>_launch any time to run it again (it uses this file).
  The run/exclude combinations are generated from your lists each time the launcher runs.

DAG names - all built from DAG_NAME (set it at the top, e.g. DAG_NAME = "calendar_load_v6_default_pool"):
  calendar_load_v5_launch                    <- TRIGGER THIS to run again (also runs once on deploy)
  calendar_load_v5_dag_0001 ... (NUM_DAGS)   <- the test DAGs
  calendar_load_v5_summary                   <- OPEN THIS for the results (task "summary" -> Logs)
  To rename: change DAG_NAME only. The old DAGs stop running (they are no longer in the file).

What each test DAG does
  Builds CustomCalendarTimetable (imported from your plugin custom_calendar_timetable.py)
  for its calendar combination and asks it for the next run,
  exactly like the scheduler does, and records:
    FETCH TIME    how long your timetable took to give the next run
    DAG RUN TIME  pod start + task time (incl. the hold) = total
    NEXT RUN      what your timetable returned
  It then holds for HOLD_SECONDS so all DAGs overlap, and reports its result to the summary.

How it runs
  The launcher emits one Airflow ASSET event ("go") with the combinations and a new batch id.
  All test DAGs and the summary are scheduled on that asset, so they start together.
  Each test DAG reports its result as an asset event ("results"); the summary waits for all
  results of THAT batch only, so earlier runs never mix in.

For ALL DAGs to really run at the same time, Airflow must allow it (the DAG file cannot):
  * The test tasks run in default_pool (shared; usually 128 slots), so they run in waves, and they do
    not take slots from default_pool. The launcher and the summary stay in default_pool.
  * [core] parallelism must be >= the number of test DAGs, and Kubernetes must run that many pods.

SAFE FOR THE SCHEDULER: the test DAGs are started by an asset event, NOT scheduled by CustomCalendarTimetable.
The plugin is called inside each task, so a calendar with no data gives a red line in that DAG's log and the
summary - it cannot crash the scheduler.
  The summary shows "PARALLEL x of N ran together" so you can see what you actually got.
"""
from collections import defaultdict
from datetime import datetime, timedelta, timezone
import logging
import time

from airflow.sdk import DAG, Asset
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.sensors.python import PythonSensor

# ---- your calendar plugin: plugins/custom_calendar_timetable.py ----
import custom_calendar_timetable as calendar_plugin
from custom_calendar_timetable import CustomCalendarTimetable

try:
    from airflow.sdk import PokeReturnValue
except ImportError:  # older layout
    from airflow.sensors.base import PokeReturnValue

# ====================== FILL IN YOUR CALENDARS HERE ======================
# Name of this test: every DAG name is built from it (letters, digits, _ only).
#   calendar_load_v5_launch, calendar_load_v5_dag_0001 ..., calendar_load_v5_summary
DAG_NAME = "calendar_load_v6_default_pool"

# One entry per line:
#   "run_calendar"                          -> run calendar only
#   ("run_calendar", "exclude_calendar")    -> run calendar + exclude calendar
#   Use only calendars that HAVE future dates (GET_RUN_DATES returns only today and later).
CALENDARS = [
    "prf_nyse_business_next_day",
    ("prf_nyse_business_next_day", "nyse_holidays"),
    "sat_business_day_01_cal",
    ("sat_business_day_01_cal", "nyse_holidays"),
    "sat_canada_business_day",
]
NUM_DAGS = 1000                  # set 10 for a first dry run, then 1000 (DAGs are shared out over the entries)
POOL = ""                        # "" = default_pool (shared with other DAGs; usually 128 slots)
MEASURE_MEMORY_CACHE = True      # ask the plugin a 2nd time in the same pod, to show the MEMORY CACHE time
HOLD_SECONDS_SETTING = 60        # short hold: default_pool runs ~128 at a time, so tasks run in waves
#   With the pool set to 100-200 slots, only that many test tasks run at once and the rest wait their turn:
#   1000 DAGs then take roughly 1000 / slots x (hold + pod start). PARALLEL in the summary will show the pool size.
# =========================================================================

# =============================== OTHER SETTINGS ==========================
MAX_WAIT_SECONDS = 10800         # summary stops waiting after 3 h (1000 tasks in waves of ~128)
SHOW_EVERY_DAG = True            # summary: one line per DAG in the details table
# =========================================================================

START_DATE = datetime(2026, 12, 1, tzinfo=timezone.utc)
NUM = max(1, int(NUM_DAGS))
HOLD_SECONDS = int(HOLD_SECONDS_SETTING)
PREFIX = DAG_NAME.strip()
if not PREFIX or not all(c.isalnum() or c in "_-." for c in PREFIX):
    raise ValueError(f"DAG_NAME may contain only letters, digits, _ - . (got {DAG_NAME!r})")
GO = Asset(f"{PREFIX}_go")
RESULTS = Asset(f"{PREFIX}_results")
WIDTH = max(4, len(str(NUM)))
SLOT_IDS = [f"{PREFIX}_dag_{i:0{WIDTH}d}" for i in range(1, NUM + 1)]
log = logging.getLogger("airflow.task")
BAR = "█" * 100


# ------------------------------------------------------------------ helpers
def _clean_list(values):
    if isinstance(values, str):                       # tolerate "a, b, c" in one string
        values = values.replace("\n", ",").split(",")
    out = []
    for v in values or []:
        v = str(v).strip()
        if v and v not in out:
            out.append(v)
    return out


def build_entries():
    """CALENDARS from the file, checked: [(run_calendar, exclude_calendar_or_None), ...]."""
    entries = []
    for item in CALENDARS:
        if isinstance(item, (tuple, list)):
            r, e = (list(item) + [None, None])[:2]
        else:
            r, e = item, None
        r = str(r).strip() if r else ""
        e = str(e).strip() if e else None
        if not r:
            raise ValueError(f"CALENDARS: every entry needs a run calendar, got {item!r}")
        if "<" in r or ">" in r or (e and ("<" in e or ">" in e)):
            raise ValueError(f"Replace the placeholder calendar name in CALENDARS: {item!r}")
        if (r, e) not in entries:
            entries.append((r, e))
    if not entries:
        raise ValueError("CALENDARS is empty - add at least one entry at the top of the file")
    return entries


def _assignment(info, slot):
    """(run_calendar, exclude_calendar) for this DAG in this batch, or None if the DAG is unused."""
    entries = info.get("entries") or []
    if not entries or slot > int(info.get("num", 0)):
        return None
    return tuple(entries[(slot - 1) % len(entries)])


def _active_slot_ids(info):
    return [SLOT_IDS[i - 1] for i in range(1, min(NUM, int(info.get("num", 0))) + 1)
            if _assignment(info, i) is not None]


def _batch_extra(batch):
    return {"batch_id": batch, "entries": [list(c) for c in build_entries()],
            "num": NUM, "hold_seconds": int(HOLD_SECONDS)}


def _ms(v):
    return "n/a" if v is None else f"{round(v * 1000)} ms"


def _pct(values, p):
    if not values:
        return None
    s = sorted(values)
    return s[max(0, min(len(s) - 1, round(p / 100 * (len(s) - 1))))]


def _launch_info(context):
    """The 'go' event extra (combinations, batch id, settings) that started this run."""
    try:
        for _asset, events in (context.get("triggering_asset_events") or {}).items():
            for ev in reversed(list(events)):
                extra = getattr(ev, "extra", None) or {}
                if extra.get("batch_id"):
                    return extra
    except Exception:
        pass
    return _batch_extra(f"manual-{context.get('run_id')}")


def _use_task_safe_airflow_access(module):
    """Run the timetable inside a TASK the way Airflow 3 allows.

    Your timetable uses airflow.models.Variable / Connection. That talks to Airflow's database
    directly, which works in the scheduler but is blocked inside a task in Airflow 3
    ("RuntimeError: Session must be set before!" on Variable.set / Variable.delete).
    For THIS test process only, point the module at the task-safe airflow.sdk versions, which do
    the same reads/writes through the route tasks are allowed to use. The timetable file itself
    and the scheduler are not changed.
    """
    done = []
    try:
        from airflow.sdk import Variable as SdkVariable
    except ImportError:
        SdkVariable = None
    try:
        from airflow.sdk import Connection as SdkConnection
    except ImportError:
        SdkConnection = None

    if SdkVariable is not None and hasattr(module, "Variable"):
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
                log.info(f"[CAL-TEST] Variable.delete not available in this Airflow version - skipped for {key}")
                return None

        module.Variable = TaskSafeVariable
        done.append("Variable -> airflow.sdk.Variable")

    # Connection is left as it is: the plugin first uses PostgresHook (works in tasks), and its
    # metadata-DB fallback needs the real Connection model.
    return done


# ------------------------------------------------------------------ launcher
def launch(**context):
    import secrets

    now = datetime.now(timezone.utc)
    batch = f"{now:%Y%m%dT%H%M%S}{now.microsecond // 1000:03d}-{secrets.token_hex(3)}"
    extra = _batch_extra(batch)
    extra["launched_utc"] = now.isoformat(timespec="milliseconds")
    context["outlet_events"][GO].extra = extra
    active = _active_slot_ids(extra)

    log.warning(BAR)
    log.warning(f"██  LAUNCHED BATCH {batch}   {len(active)} test DAGs   {len(extra['entries'])} calendar entries   "
                f"hold {HOLD_SECONDS} s")
    log.warning(f"██  pool: {POOL.strip() or 'default_pool'}   results: open {PREFIX}_summary")
    log.warning(BAR)
    per = defaultdict(int)
    for i in range(1, NUM + 1):
        a_ = _assignment(extra, i)
        if a_:
            per[a_] += 1
    lines = [f"  {'RUN CALENDAR':<36} {'EXCLUDE CALENDAR':<30} DAGs"]
    for r, e in [tuple(x) for x in extra["entries"]]:
        lines.append(f"  {r:<36} {(e or '-'):<30} {per.get((r, e), 0)}")
    log.info("[CAL-TEST] calendars in this batch\n" + "\n".join(lines))
    if len(extra["entries"]) > NUM:
        log.error(f"██  {len(extra['entries']) - NUM} entries get NO DAG - raise NUM_DAGS")
    return {"batch_id": batch, "test_dags": len(active)}


# ------------------------------------------------------------------ which cache layer answered
# Layer names shown in the summary:
#   MEMORY CACHE    the plugin's in-memory cache of this process (fastest, ~0-1 ms)
#   VARIABLE CACHE  the shared cache in the Airflow Variable cached_dates_for_<calendar> (~tens of ms)
#   DB              the calendar database: CALENDAR.GET_RUN_DATES was called (~100-300 ms, writes an audit row)
#   LOCK-WAIT       another process was refreshing the same calendar; cached dates were used if there were any
#   BACK-OFF        the calendar returned no dates within the last hour; no DB call
_MARKS = [("DB", "Invoking GET_RUN_DATES"), ("LOCK-WAIT", "already in progress"),
          ("BACK-OFF", "Skipping GET_RUN_DATES"), ("INVALID CACHE", "Ignoring invalid metadata cache"),
          ("VARIABLE CACHE", "Cache refreshed from variable")]
PATH_ORDER = ["MEMORY CACHE", "VARIABLE CACHE", "DB", "LOCK-WAIT", "BACK-OFF", "INVALID CACHE"]


class _Capture(logging.Handler):
    """Collects the plugin's own log lines of THIS thread, to tell which layer answered."""
    def __init__(self):
        import threading
        super().__init__(logging.INFO)
        self.lines, self.thread = [], threading.get_ident()

    def emit(self, record):
        if record.thread == self.thread:
            self.lines.append(record.getMessage())


def _path_of(lines):
    text = "\n".join(lines)
    for name, mark in _MARKS:          # first match wins: DB beats VARIABLE (an expired Variable is read first)
        if mark in text:
            return name
    return "MEMORY CACHE"              # no plugin log line = answered from the process's in-memory cache


def _ask(tt, started):
    """One plugin call exactly like the scheduler: (seconds, next_run, error, path)."""
    import traceback
    from airflow.timetables.base import TimeRestriction
    plugin_log = getattr(calendar_plugin, "log", logging.getLogger(calendar_plugin.__name__))
    if plugin_log.getEffectiveLevel() > logging.INFO:
        plugin_log.setLevel(logging.INFO)
    cap = _Capture()
    plugin_log.addHandler(cap)
    t0 = time.perf_counter()
    try:
        nxt = tt.next_dagrun_info(last_automated_data_interval=None,
                                  restriction=TimeRestriction(earliest=started, latest=None, catchup=False))
        return round(time.perf_counter() - t0, 4), (str(nxt.run_after) if nxt else None), None, _path_of(cap.lines)
    except Exception as exc:
        log.info("[CAL-TEST] full error traceback (shows the exact line that failed):\n" + traceback.format_exc())
        return round(time.perf_counter() - t0, 4), None, f"{type(exc).__name__}: {exc}", _path_of(cap.lines)
    finally:
        plugin_log.removeHandler(cap)


# ------------------------------------------------------------------ test task (one per DAG)
def probe(slot, **context):
    import traceback

    from airflow.timetables.base import TimeRestriction

    patched = _use_task_safe_airflow_access(calendar_plugin)

    info = _launch_info(context)
    batch = info["batch_id"]
    dag_id = context["dag"].dag_id
    assigned = _assignment(info, slot)
    if assigned is None:
        log.info(f"[CAL-TEST] {dag_id}: not used in batch {batch} - skipping")
        return {"batch_id": batch, "dag_id": dag_id, "skipped": True}

    run_cal, excl_cal = assigned
    # exactly how this DAG calls your plugin (shown in the log)
    plugin_call = (f"CustomCalendarTimetable(run_calendar={run_cal!r}, exclude_calendar={excl_cal!r})")
    hold = int(info.get("hold_seconds", HOLD_SECONDS))
    started = datetime.now(timezone.utc)

    # ---- FETCH: build the timetable and ask for the next run, exactly like the scheduler ----
    # ask 1: this pod's memory cache is empty, so the VARIABLE CACHE or the DB answers (shows which, how long)
    # ask 2 (MEASURE_MEMORY_CACHE): the same question again, answered from this pod's MEMORY CACHE
    try:
        tt = CustomCalendarTimetable(
            run_calendar=run_cal,          # e.g. "prf_nyse_business_next_day"
            exclude_calendar=excl_cal,     # e.g. "nyse_holidays", or None = no exclude calendar
        )
        fetch_sec, next_run, error, path = _ask(tt, started)
        mem_sec = mem_path = None
        if MEASURE_MEMORY_CACHE and not error:
            mem_sec, _n2, _e2, mem_path = _ask(tt, started)
    except Exception as exc:               # the plugin could not even be built
        fetch_sec, next_run, error, path = 0.0, None, f"{type(exc).__name__}: {exc}", "BUILD"
        mem_sec = mem_path = None
        log.info("[CAL-TEST] full error traceback:\n" + traceback.format_exc())

    log.info(f"[CAL-TEST] {dag_id}: timetable CustomCalendarTimetable (custom_calendar_timetable plugin); "
             f"task-safe access: {', '.join(patched) or 'not needed / not available'}")
    problem = bool(error or next_run is None)
    emit = log.error if problem else log.warning          # yellow = fine, red = look at this DAG
    emit(BAR)
    emit(f"██  2nd ask           : {_ms(mem_sec) if mem_sec is not None else '-'}   answered by: {mem_path or '-'}")
    emit(f"██  FETCH TIME        : {'FAILED' if error else _ms(fetch_sec)}   answered by: {path}"
         + ("" if error else f"   ({fetch_sec} s)"))
    emit(f"██  plugin called as  : {plugin_call}")
    emit(f"██  run_calendar      : {run_cal}")
    emit(f"██  exclude_calendar  : {excl_cal or '-'}")
    emit("██  next run          : " + (error if error else (next_run or "NONE - no error raised; calendar missing in DB or no future dates")))
    emit(BAR)

    dag_run = context.get("dag_run")
    run_start = getattr(dag_run, "start_date", None) or getattr(dag_run, "queued_at", None)
    lag = round((started - run_start).total_seconds(), 2) if run_start else None

    time.sleep(hold)   # keeps all DAGs running at the same time

    finished = datetime.now(timezone.utc)
    run_s = round((finished - started).total_seconds(), 2)
    total = None if lag is None else round(lag + run_s, 2)
    emit(f"██  DAG RUN TIME      : TOTAL {total} s   (pod start {lag} s + task {run_s} s incl. {hold} s hold)")
    emit(BAR)

    result = {
        "batch_id": batch, "dag_id": dag_id, "slot": slot,
        "set": "run only" if not excl_cal else "run + exclude",
        "run_calendar": run_cal, "exclude_calendar": excl_cal,
        "fetch_sec": fetch_sec, "path": path, "mem_sec": mem_sec, "mem_path": mem_path,
        "next_run_after": next_run, "error": error,
        "started_utc": started.isoformat(timespec="milliseconds"),
        "finished_utc": finished.isoformat(timespec="milliseconds"),
        "lag_s": lag, "hold_s": hold, "run_s": run_s, "total_s": total,
    }
    context["outlet_events"][RESULTS].extra = result     # -> read by the summary
    return result


# ------------------------------------------------------------------ summary: wait, then report
def _collect(context):
    """All results of this batch reported so far: (info, {dag_id: result}, expected dag_ids)."""
    info = _launch_info(context)
    batch = info["batch_id"]
    expected = set(_active_slot_ids(info))
    found = {}
    events = context["inlet_events"][RESULTS]
    try:
        recent = list(events[-(NUM * 3):])
    except Exception:
        recent = list(events)
    for ev in recent:
        ex = getattr(ev, "extra", None) or {}
        if ex.get("batch_id") == batch and ex.get("dag_id") in expected and not ex.get("skipped"):
            found[ex["dag_id"]] = ex
    return info, found, expected


def wait_for_results(**context):
    """Sensor (reschedule mode): done when all results of this batch are in, or time is up."""
    info, found, expected = _collect(context)
    batch = info["batch_id"]
    dag_run = context.get("dag_run")
    start = getattr(dag_run, "start_date", None) or datetime.now(timezone.utc)
    waited = int((datetime.now(timezone.utc) - start).total_seconds())
    done = len(found) == len(expected) or waited >= MAX_WAIT_SECONDS
    log.info(f"[CAL-TEST-SUMMARY] batch {batch}: {len(found)}/{len(expected)} DAGs reported "
             f"(waited {waited}s){'  -> done' if done else ''}")
    return PokeReturnValue(is_done=done, xcom_value={"info": info, "results": list(found.values())})


def summarize(**context):
    data = context["ti"].xcom_pull(task_ids="wait_for_results") or {}
    info, rows = data.get("info", {}), data.get("results", [])
    if not info:      # wait_for_results failed (e.g. its pod could not start): report what has arrived so far
        info, found, _ = _collect(context)
        rows = list(found.values())
        log.error("[CAL-TEST-SUMMARY] wait_for_results did not finish - reporting the results that arrived "
                  "so far; DAGs still running show as missing")
    batch = info.get("batch_id", "?")
    expected = _active_slot_ids(info) if info else []
    num = len(expected)
    by_id = {r["dag_id"]: r for r in rows}
    missing = [d for d in expected if d not in by_id]

    ok = [r for r in rows if not r.get("error")]
    fetch = [r["fetch_sec"] for r in ok if r.get("fetch_sec") is not None]
    errors = [r for r in rows if r.get("error")]
    no_next = [r for r in ok if not r.get("next_run_after")]
    totals = [r["total_s"] for r in rows if r.get("total_s") is not None]
    runs = [r["run_s"] for r in rows if r.get("run_s") is not None]
    lags = [r["lag_s"] for r in rows if r.get("lag_s") is not None]

    ev = []
    for r in rows:
        ev += [(datetime.fromisoformat(r["started_utc"]), 1), (datetime.fromisoformat(r["finished_utc"]), -1)]
    peak = cur = 0
    for _, d in sorted(ev, key=lambda e: (e[0], e[1])):
        cur += d
        peak = max(peak, cur)
    starts = [datetime.fromisoformat(r["started_utc"]) for r in rows]
    ends = [datetime.fromisoformat(r["finished_utc"]) for r in rows]
    spread = round((max(starts) - min(starts)).total_seconds(), 1) if starts else None
    wall = round((max(ends) - min(starts)).total_seconds(), 1) if starts else None

    groups = defaultdict(list)
    for r in rows:
        groups[(r.get("run_calendar") or "-", r.get("exclude_calendar") or "-")].append(r)
    inconsistent = sum(1 for rs in groups.values()
                       if len({str(x.get("next_run_after")) for x in rs if not x.get("error")}) > 1)

    def avg(v):
        return sum(v) / len(v) if v else None

    def stats(vals):
        if not vals:
            return "MIN n/a   AVG n/a   P95 n/a   MAX n/a"
        return f"MIN {_ms(min(vals))}   AVG {_ms(avg(vals))}   P95 {_ms(_pct(vals, 95))}   MAX {_ms(max(vals))}"

    def secs(vals):
        return "n/a" if not vals else f"min {min(vals)} s   avg {round(avg(vals), 1)} s   max {max(vals)} s"

    issues = []
    if missing:
        issues.append(f"{len(missing)} missing")
    if errors:
        issues.append(f"{len(errors)} errors")
    if no_next:
        issues.append(f"{len(no_next)} NO NEXT RUN")
    if inconsistent:
        issues.append(f"{inconsistent} inconsistent")
    if rows and peak < num:
        issues.append(f"only {peak}/{num} ran together")
    status = "OK" if not issues else "CHECK: " + ", ".join(issues)

    by_path = {}
    for pth in PATH_ORDER + sorted({r.get("path") or "?" for r in rows} - set(PATH_ORDER)):
        vals = [r for r in rows if (r.get("path") or "?") == pth]
        if vals:
            by_path[pth] = vals

    mem = [r["mem_sec"] for r in rows if r.get("mem_sec") is not None]

    def banner():
        emit = log.warning if not issues else log.error          # yellow = OK, red = something to check
        emit(BAR)
        emit(f"██  >>> CALENDAR TEST RESULT <<<   batch {batch}")
        emit(BAR)
        emit(f"██  STATUS          {status}")
        emit(f"██  DAGs            {len(rows)}/{num} reported   {len(groups)} calendar combinations")
        emit(f"██  FETCH TIME      avg {_ms(avg(fetch))}   max {_ms(max(fetch) if fetch else None)}")
        emit(f"██  1st ASK FROM    " + "   ".join(f"{k} {len(v)}" for k, v in by_path.items())
             + "   (each pod starts with an empty memory cache)")
        if mem:
            emit(f"██  2nd ASK FROM    MEMORY CACHE {sum(1 for r in rows if r.get('mem_path') == 'MEMORY CACHE')}   "
                 f"avg {_ms(avg(mem))}   max {_ms(max(mem))}")
        emit(f"██  DAG RUN TIME    avg {round(avg(totals), 1) if totals else 'n/a'} s   "
             f"max {max(totals) if totals else 'n/a'} s   "
             f"(= {info.get('hold_seconds')} s hold + avg {round(avg(lags), 1) if lags else 'n/a'} s pod start)")
        emit(f"██  PARALLEL        {peak} of {num} ran together   (pool: {POOL.strip() or 'default_pool'})")
        emit(BAR)

    # ==== 1) RESULT BANNER ====
    banner()

    # ==== 2) details - plain lines ====
    d = ["", "FETCH TIME (how long the timetable took to give the next run)",
         f"  all DAGs        {stats(fetch)}"]
    for set_name in ("run only", "run + exclude"):
        vals = [r["fetch_sec"] for r in ok if r["set"] == set_name]
        if vals:
            d.append(f"  {set_name:<15} {stats(vals)}   ({len(vals)} DAGs)")
    d += ["", "FETCH TIME BY LAYER  (MEMORY CACHE = this process's memory, VARIABLE CACHE = shared Airflow "
              "Variable, DB = calendar database)"]
    for pth, rs in by_path.items():
        vals = [r["fetch_sec"] for r in rs if r.get("fetch_sec") is not None and not r.get("error")]
        errs = sum(1 for r in rs if r.get("error"))
        d.append(f"  1st ask {pth:<15} {len(rs):>5} DAGs   {stats(vals)}" + (f"   ({errs} with error)" if errs else ""))
    if mem:
        d.append(f"  2nd ask {'MEMORY CACHE':<15} {len(mem):>5} DAGs   {stats(mem)}")
    d += ["", "DAG RUN TIME",
          f"  total (DAG run)       {secs(totals)}",
          f"  task                  {secs(runs)}   (includes {info.get('hold_seconds')} s hold)",
          f"  start lag (pod start) {secs(lags)}",
          f"  parallel              peak {peak} of {num} together   start spread {spread} s   "
          f"first start -> last finish {wall} s"]
    if starts:
        d.append(f"  test window (UTC)     {min(starts).isoformat(timespec='seconds')} -> "
                 f"{max(ends).isoformat(timespec='seconds')}")
    if rows and peak < num:
        d.append(f"  -> not all ran at once: check free pool slots, [core] parallelism, Kubernetes capacity, "
                 f"or raise HOLD_SECONDS above the start spread ({spread} s)")

    d += ["", "PER CALENDAR COMBINATION (same combination must give ONE next run)"]
    hdr = (f"  {'RUN CALENDAR':<34} {'EXCLUDE CALENDAR':<28} {'DAGs':>5}  {'FETCH avg':>10} {'max':>8}  "
           f"{'1st ASK FROM':<34} {'DAG RUN avg':>11}  NEXT RUN")
    d += [hdr, "  " + "-" * (len(hdr) - 2)]
    for (run_cal, excl_cal), rs in sorted(groups.items()):
        good = [x for x in rs if not x.get("error")]
        vals = [x["fetch_sec"] for x in good]
        tots = [x["total_s"] for x in rs if x.get("total_s") is not None]
        nexts = sorted({str(x.get("next_run_after")) for x in good})
        nxt = "-" if not nexts else (nexts[0] if len(nexts) == 1 else f"{len(nexts)} DIFFERENT")
        nxt = "NONE (no next run)" if nxt == "None" else nxt
        mark = "   <-- check" if (len(good) != len(rs) or len(nexts) != 1 or nxt.startswith("NONE")) else ""
        pc = defaultdict(int)
        for x in rs:
            pc[x.get("path") or "?"] += 1
        paths = " ".join(f"{k} {v}" for k, v in sorted(pc.items(), key=lambda kv: -kv[1]))
        d.append(f"  {run_cal[:34]:<34} {excl_cal[:28]:<28} {len(rs):>5}  {_ms(avg(vals)):>10} "
                 f"{_ms(max(vals) if vals else None):>8}  {paths[:34]:<34} "
                 f"{(str(round(avg(tots), 1)) + ' s') if tots else 'n/a':>11}  {nxt}{mark}")

    if SHOW_EVERY_DAG and rows:
        d += ["", "EVERY DAG: calendars used, fetch time, DAG run time"]
        w = max([len("DAG")] + [len(r["dag_id"]) for r in rows] + [len(x) for x in missing])
        hdr = (f"  {'DAG':<{w}} {'RUN CALENDAR':<34} {'EXCLUDE CALENDAR':<28} {'1st ASK FROM':<14} {'FETCH TIME':>10} "
               f"{'MEMORY 2nd':>10}  {'lag s':>7} {'run s':>7} {'TOTAL s':>8}  NEXT RUN")
        d += [hdr, "  " + "-" * (len(hdr) - 2)]
        for r in sorted(rows, key=lambda x: x["dag_id"]):
            fail = bool(r.get("error"))
            nxt = r["error"] if fail else (r.get("next_run_after") or "NONE (no next run)")
            mark = "   <-- check" if (fail or not r.get("next_run_after")) else ""
            d.append(f"  {r['dag_id']:<{w}} {(r.get('run_calendar') or '-')[:34]:<34} "
                     f"{(r.get('exclude_calendar') or '-')[:28]:<28} {(r.get('path') or '?'):<14} "
                     f"{('FAILED' if fail else _ms(r.get('fetch_sec'))):>10} {_ms(r.get('mem_sec')):>10}  "
                     f"{str(r.get('lag_s')):>7} {str(r.get('run_s')):>7} {str(r.get('total_s')):>8}  {nxt}{mark}")
        for m_ in missing:
            d.append(f"  {m_:<{w}} no result   <-- check")
    log.info("[CAL-TEST-SUMMARY] details\n" + "\n".join(d))

    # ==== 3) problems - red, only if there are any ====
    if issues:
        log.error(BAR)
        log.error("██  PROBLEMS")
        for kind, items in (("ERROR", errors), ("NO NEXT RUN", no_next)):
            grouped = defaultdict(list)
            for r in items:
                grouped[(r.get("run_calendar"), r.get("exclude_calendar") or "-", r.get("error") or "")].append(r["dag_id"])
            for (run_cal, excl_cal, err), dags in sorted(grouped.items()):
                sample = ", ".join(sorted(dags)[:3]) + (" ..." if len(dags) > 3 else "")
                log.error(f"██  {kind:<12} run={run_cal}  exclude={excl_cal}   {len(dags)} DAGs   e.g. {sample}"
                          + (f"   -> {err}" if err else ""))
        if missing:
            log.error(f"██  MISSING      {len(missing)} DAGs did not report: {missing[:15]}"
                      + (" ..." if len(missing) > 15 else ""))
        if inconsistent:
            log.error(f"██  INCONSISTENT {inconsistent} combination(s) gave different next runs")
        if rows and peak < num:
            log.error(f"██  PARALLEL     only {peak} of {num} ran together - check free pool slots, "
                      f"[core] parallelism, Kubernetes capacity, HOLD_SECONDS vs start spread {spread} s")
        log.error(BAR)

    # ==== 4) the same banner again at the very end ====
    banner()

    return {"batch_id": batch, "status": status, "reported": len(rows), "expected": num,
            "missing": len(missing), "errors": len(errors), "no_next_run": len(no_next),
            "inconsistent": inconsistent, "peak": peak,
            "fetch_avg_ms": round(avg(fetch) * 1000) if fetch else None,
            "fetch_max_ms": round(max(fetch) * 1000) if fetch else None,
            "answered_by": {k: len(v) for k, v in by_path.items()},
            "memory_cache_avg_ms": round(avg(mem) * 1000, 2) if mem else None,
            "dag_run_avg_s": round(avg(totals), 1) if totals else None}


# ------------------------------------------------------------------ DAGs
COMMON = dict(start_date=START_DATE, catchup=False, is_paused_upon_creation=False)
TAGS = ["calendar-test", f"test:{PREFIX}"]

with DAG(
    dag_id=f"{PREFIX}_launch",
    schedule="@once",                       # runs once on deploy; click Trigger to run again any time
    max_active_runs=1,
    tags=TAGS + ["launcher"],
    doc_md=f"Trigger to (re)start the calendar test. Calendars come from the file "
           f"(section FILL IN YOUR CALENDARS HERE). Results: `{PREFIX}_summary`.",
    default_args={"retries": 0},
    **COMMON,
) as launch_dag:
    PythonOperator(task_id="launch", python_callable=launch, outlets=[GO])
globals()[launch_dag.dag_id] = launch_dag

for slot, dag_id in enumerate(SLOT_IDS, start=1):
    with DAG(
        dag_id=dag_id,
        schedule=[GO],                      # started by every launch
        max_active_runs=1,
        tags=TAGS + ["test-dag"],
        doc_md="Calendar test DAG. Its calendars are chosen per launch - see the probe log.",
        default_args={"retries": 0, "execution_timeout": timedelta(minutes=60)},
        **COMMON,
    ) as dag:
        PythonOperator(task_id="probe", python_callable=probe, op_kwargs={"slot": slot},
                       outlets=[RESULTS], **({"pool": POOL.strip()} if POOL.strip() else {}))
    globals()[dag_id] = dag

with DAG(
    dag_id=f"{PREFIX}_summary",
    schedule=[GO],                          # starts with every launch and waits for that batch
    max_active_runs=1,
    tags=TAGS + ["summary"],
    doc_md="Results of the latest launch: calendars, fetch time and DAG run time for every DAG.",
    # retries: with ~1000 test pods starting, a summary pod can fail to start; try again instead of failing
    default_args={"retries": 3, "retry_delay": timedelta(minutes=1)},
    **COMMON,
) as summary_dag:
    wait = PythonSensor(
        task_id="wait_for_results",
        python_callable=wait_for_results,
        inlets=[RESULTS],
        mode="reschedule",                  # frees its slot between checks
        poke_interval=30,
        timeout=MAX_WAIT_SECONDS + 600,
    )
    report = PythonOperator(task_id="summary", python_callable=summarize, inlets=[RESULTS],
                            trigger_rule="all_done")   # report even if the sensor failed
    wait >> report
globals()[summary_dag.dag_id] = summary_dag
