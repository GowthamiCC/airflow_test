"""
Airflow DAG file - calendar load test (Airflow 3.0). Re-runnable at any time.
Self-contained: does NOT need calendar_load_test_common.py.

WHERE TO PUT YOUR CALENDARS
  In THIS file, in the section "FILL IN YOUR CALENDARS HERE" below. Deploy, then:
    * the test runs once automatically after deploy, and
    * click "Trigger" on <DAG_NAME>_launch any time to run it again (it uses this file).
  The run/exclude combinations are generated from your lists each time the launcher runs.

DAG names - all built from DAG_NAME (set it at the top, e.g. DAG_NAME = "calendar_test"):
  calendar_test_launch                    <- TRIGGER THIS to run again (also runs once on deploy)
  calendar_test_dag_0001 ... (NUM_DAGS)   <- the test DAGs
  calendar_test_summary                   <- OPEN THIS for the results (task "summary" -> Logs)
  To rename: change DAG_NAME only. The old DAGs stop running (they are no longer in the file).

What each test DAG does
  Builds your timetable (TIMETABLE_MODULE.TIMETABLE_CLASS, default
  custom_calendar_timetable.CustomCalendarTimetable) for its calendar combination and asks it for the next run,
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
  * POOL below must have >= NUM_DAGS free slots (default_pool has 550). For 1000 DAGs create
    a pool with 1000+ slots in Admin -> Pools (e.g. "calendar_test_pool") and set POOL to it.
  * [core] parallelism must be >= NUM_DAGS, and Kubernetes must be able to run that many pods.
  The summary shows "PARALLEL x of N ran together" so you can see what you actually got.
"""
from collections import defaultdict
from datetime import datetime, timedelta, timezone
import logging
import time

from airflow.sdk import DAG, Asset
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.sensors.python import PythonSensor

try:
    from airflow.sdk import PokeReturnValue
except ImportError:  # older layout
    from airflow.sensors.base import PokeReturnValue

# ====================== FILL IN YOUR CALENDARS HERE ======================
# Name of this test: every DAG name is built from it (letters, digits, _ only).
#   calendar_test_launch, calendar_test_dag_0001 ..., calendar_test_summary
DAG_NAME = "calendar_test"

# Run calendar names - one per line, in quotes, each followed by a comma.
RUN_CALENDARS = [
    "prf_nyse_business_next_day",
    # "<run_calendar_2>",
    # "<run_calendar_3>",
]

# Exclude calendar names - same format. Leave the list empty [] for run calendars only.
EXCLUDE_CALENDARS = [
    "nyse_holidays",
    # "<exclude_calendar_2>",
]

INCLUDE_RUN_ONLY = True          # True = also test every run calendar WITHOUT an exclude calendar
COMBINATION_MODE = "cross"       # "cross" = every run x every exclude | "pairs" = matched by position
NUM_DAGS = 10                    # how many test DAGs to create and run: try 10 first, then 1000
HOLD_SECONDS = 60                # how long each DAG stays running so they overlap (1000 DAGs: 240)
# =========================================================================

# =============================== OTHER SETTINGS ==========================
# Where your timetable lives: the plugin file name (without .py) and the class name in it.
TIMETABLE_MODULE = "custom_calendar_timetable"      # plugins/custom_calendar_timetable.py
TIMETABLE_CLASS = "CustomCalendarTimetable"
POOL = "default_pool"            # set to a pool with >= NUM_DAGS slots for full parallel (see header)
MAX_WAIT_SECONDS = 5400          # summary stops waiting after 90 min
SHOW_EVERY_DAG = True            # summary: one line per DAG in the details table
# =========================================================================

START_DATE = datetime(2026, 12, 1, tzinfo=timezone.utc)
NUM = max(1, int(NUM_DAGS))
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


def build_combinations(run_calendars, exclude_calendars, include_run_only=True, mode="cross"):
    """[(run_calendar, exclude_calendar_or_None), ...] generated from your lists."""
    runs, excls = _clean_list(run_calendars), _clean_list(exclude_calendars)
    left = [c for c in runs + excls if "<" in c or ">" in c]
    if left:
        raise ValueError(f"Replace the placeholder calendar names in the file: {left}")
    if not runs:
        raise ValueError("RUN_CALENDARS is empty - add at least one run calendar")
    combos = [(r, None) for r in runs] if (include_run_only or not excls) else []
    if excls:
        if mode == "pairs":
            n = max(len(runs), len(excls))
            combos += [(runs[i % len(runs)], excls[i % len(excls)]) for i in range(n)]
        else:
            combos += [(r, e) for r in runs for e in excls]
    return combos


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
    combos = build_combinations(RUN_CALENDARS, EXCLUDE_CALENDARS, INCLUDE_RUN_ONLY, COMBINATION_MODE)
    return {"batch_id": f"manual-{context.get('run_id')}", "combos": [list(c) for c in combos],
            "num_dags": NUM, "hold_seconds": HOLD_SECONDS}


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

    if SdkConnection is not None and hasattr(module, "Connection"):
        class TaskSafeConnection:
            @staticmethod
            def get_connection_from_secrets(conn_id):
                return SdkConnection.get(conn_id)

        module.Connection = TaskSafeConnection
        done.append("Connection -> airflow.sdk.Connection")
    return done


def _import_timetable():
    """Import your timetable module and class (TIMETABLE_MODULE / TIMETABLE_CLASS at the top)."""
    import importlib

    try:
        module = importlib.import_module(TIMETABLE_MODULE)
    except ImportError as exc:
        raise ImportError(f"Cannot import the timetable module '{TIMETABLE_MODULE}' - check TIMETABLE_MODULE "
                          f"at the top of this file (plugin file name without .py): {exc}") from exc
    for name in (TIMETABLE_CLASS, "CustomCalendarTimetable", "CustomCalendarTimetables"):
        cls = getattr(module, name, None)
        if cls is not None:
            return module, cls
    raise ImportError(f"'{TIMETABLE_MODULE}' has no class '{TIMETABLE_CLASS}' - check TIMETABLE_CLASS "
                      f"at the top of this file")


# ------------------------------------------------------------------ launcher
def launch(**context):
    import secrets

    combos = build_combinations(RUN_CALENDARS, EXCLUDE_CALENDARS, INCLUDE_RUN_ONLY, COMBINATION_MODE)
    now = datetime.now(timezone.utc)
    batch = f"{now:%Y%m%dT%H%M%S}{now.microsecond // 1000:03d}-{secrets.token_hex(3)}"
    extra = {
        "batch_id": batch,
        "combos": [list(c) for c in combos],
        "num_dags": NUM,
        "hold_seconds": int(HOLD_SECONDS),
        "launched_utc": now.isoformat(timespec="milliseconds"),
    }
    context["outlet_events"][GO].extra = extra

    per = defaultdict(int)
    for i in range(NUM):
        per[i % len(combos)] += 1
    log.warning(BAR)
    log.warning(f"██  LAUNCHED BATCH {batch}   {NUM} test DAGs   {len(combos)} calendar combinations   "
                f"hold {HOLD_SECONDS} s   pool {POOL}")
    log.warning(f"██  results: open {PREFIX}_summary")
    log.warning(BAR)
    lines = [f"  {'#':>4}  {'RUN CALENDAR':<36} {'EXCLUDE CALENDAR':<30} DAGs"]
    for i, (r, e) in enumerate(combos):
        lines.append(f"  {i + 1:>4}  {r:<36} {(e or '-'):<30} {per.get(i, 0)}")
    log.info("[CAL-TEST] calendar combinations in this batch\n" + "\n".join(lines))
    if len(combos) > NUM:
        log.error(f"██  {len(combos) - NUM} combinations get NO DAG - raise NUM_DAGS or shorten the lists")
    return {"batch_id": batch, "num_dags": NUM, "combinations": len(combos)}


# ------------------------------------------------------------------ test task (one per DAG)
def probe(slot, **context):
    import traceback

    from airflow.timetables.base import TimeRestriction

    ctt_module, TimetableClass = _import_timetable()
    patched = _use_task_safe_airflow_access(ctt_module)

    info = _launch_info(context)
    batch, num, combos = info["batch_id"], int(info["num_dags"]), info["combos"]
    dag_id = context["dag"].dag_id
    if slot > num:
        log.info(f"[CAL-TEST] {dag_id}: not used in batch {batch} (num_dags={num}) - skipping")
        return {"batch_id": batch, "dag_id": dag_id, "skipped": True}

    run_cal, excl_cal = combos[(slot - 1) % len(combos)]
    settings = {"run_calendar": run_cal}
    if excl_cal:
        settings["exclude_calendar"] = excl_cal
    hold = int(info.get("hold_seconds", HOLD_SECONDS))
    started = datetime.now(timezone.utc)

    # ---- FETCH: build the timetable and ask for the next run, exactly like the scheduler ----
    t0 = time.perf_counter()
    try:
        tt = TimetableClass(**settings)
        nxt = tt.next_dagrun_info(
            last_automated_data_interval=None,
            restriction=TimeRestriction(earliest=started, latest=None, catchup=False),
        )
        fetch_sec, error = round(time.perf_counter() - t0, 3), None
        next_run = str(nxt.run_after) if nxt else None
    except Exception as exc:
        fetch_sec, error, next_run = round(time.perf_counter() - t0, 3), f"{type(exc).__name__}: {exc}", None
        log.info("[CAL-TEST] full error traceback (shows the exact line that failed):\n" + traceback.format_exc())

    log.info(f"[CAL-TEST] {dag_id}: timetable class {TimetableClass.__name__}; "
             f"task-safe access: {', '.join(patched) or 'not needed / not available'}")
    problem = bool(error or next_run is None)
    emit = log.error if problem else log.warning          # yellow = fine, red = look at this DAG
    emit(BAR)
    emit(f"██  FETCH TIME        : {'FAILED' if error else _ms(fetch_sec)}" + ("" if error else f"   ({fetch_sec} s)"))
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
        "fetch_sec": fetch_sec, "next_run_after": next_run, "error": error,
        "started_utc": started.isoformat(timespec="milliseconds"),
        "finished_utc": finished.isoformat(timespec="milliseconds"),
        "lag_s": lag, "hold_s": hold, "run_s": run_s, "total_s": total,
    }
    context["outlet_events"][RESULTS].extra = result     # -> read by the summary
    return result


# ------------------------------------------------------------------ summary: wait, then report
def wait_for_results(**context):
    """Sensor (reschedule mode): done when all results of this batch are in, or time is up."""
    info = _launch_info(context)
    batch, num = info["batch_id"], int(info["num_dags"])
    expected = set(SLOT_IDS[:num])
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
    batch, num = info.get("batch_id", "?"), int(info.get("num_dags", 0))
    expected = SLOT_IDS[:num]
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

    def banner():
        emit = log.warning if not issues else log.error          # yellow = OK, red = something to check
        emit(BAR)
        emit(f"██  >>> CALENDAR TEST RESULT <<<   batch {batch}")
        emit(BAR)
        emit(f"██  STATUS          {status}")
        emit(f"██  DAGs            {len(rows)}/{num} reported   {len(groups)} calendar combinations")
        emit(f"██  FETCH TIME      avg {_ms(avg(fetch))}   max {_ms(max(fetch) if fetch else None)}")
        emit(f"██  DAG RUN TIME    avg {round(avg(totals), 1) if totals else 'n/a'} s   "
             f"max {max(totals) if totals else 'n/a'} s   "
             f"(= {info.get('hold_seconds')} s hold + avg {round(avg(lags), 1) if lags else 'n/a'} s pod start)")
        emit(f"██  PARALLEL        {peak} of {num} ran together")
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
        d.append(f"  -> not all ran at once: check pool '{POOL}' slots, [core] parallelism, Kubernetes capacity, "
                 f"or raise HOLD_SECONDS above the start spread ({spread} s)")

    d += ["", "PER CALENDAR COMBINATION (same combination must give ONE next run)"]
    hdr = (f"  {'RUN CALENDAR':<34} {'EXCLUDE CALENDAR':<28} {'DAGs':>5}  {'FETCH avg':>10} {'max':>8}  "
           f"{'DAG RUN avg':>11}  NEXT RUN")
    d += [hdr, "  " + "-" * (len(hdr) - 2)]
    for (run_cal, excl_cal), rs in sorted(groups.items()):
        good = [x for x in rs if not x.get("error")]
        vals = [x["fetch_sec"] for x in good]
        tots = [x["total_s"] for x in rs if x.get("total_s") is not None]
        nexts = sorted({str(x.get("next_run_after")) for x in good})
        nxt = "-" if not nexts else (nexts[0] if len(nexts) == 1 else f"{len(nexts)} DIFFERENT")
        nxt = "NONE (no next run)" if nxt == "None" else nxt
        mark = "   <-- check" if (len(good) != len(rs) or len(nexts) != 1 or nxt.startswith("NONE")) else ""
        d.append(f"  {run_cal[:34]:<34} {excl_cal[:28]:<28} {len(rs):>5}  {_ms(avg(vals)):>10} "
                 f"{_ms(max(vals) if vals else None):>8}  "
                 f"{(str(round(avg(tots), 1)) + ' s') if tots else 'n/a':>11}  {nxt}{mark}")

    if SHOW_EVERY_DAG and rows:
        d += ["", "EVERY DAG: calendars used, fetch time, DAG run time"]
        w = max([len("DAG")] + [len(r["dag_id"]) for r in rows] + [len(x) for x in missing])
        hdr = (f"  {'DAG':<{w}} {'RUN CALENDAR':<34} {'EXCLUDE CALENDAR':<28} {'FETCH TIME':>10}  "
               f"{'lag s':>7} {'run s':>7} {'TOTAL s':>8}  NEXT RUN")
        d += [hdr, "  " + "-" * (len(hdr) - 2)]
        for r in sorted(rows, key=lambda x: x["dag_id"]):
            fail = bool(r.get("error"))
            nxt = r["error"] if fail else (r.get("next_run_after") or "NONE (no next run)")
            mark = "   <-- check" if (fail or not r.get("next_run_after")) else ""
            d.append(f"  {r['dag_id']:<{w}} {(r.get('run_calendar') or '-')[:34]:<34} "
                     f"{(r.get('exclude_calendar') or '-')[:28]:<28} "
                     f"{('FAILED' if fail else _ms(r.get('fetch_sec'))):>10}  "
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
            log.error(f"██  PARALLEL     only {peak} of {num} ran together - check pool '{POOL}', "
                      f"[core] parallelism, Kubernetes capacity, HOLD_SECONDS vs start spread {spread} s")
        log.error(BAR)

    # ==== 4) the same banner again at the very end ====
    banner()

    return {"batch_id": batch, "status": status, "reported": len(rows), "expected": num,
            "missing": len(missing), "errors": len(errors), "no_next_run": len(no_next),
            "inconsistent": inconsistent, "peak": peak,
            "fetch_avg_ms": round(avg(fetch) * 1000) if fetch else None,
            "fetch_max_ms": round(max(fetch) * 1000) if fetch else None,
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
                       outlets=[RESULTS], pool=POOL)
    globals()[dag_id] = dag

with DAG(
    dag_id=f"{PREFIX}_summary",
    schedule=[GO],                          # starts with every launch and waits for that batch
    max_active_runs=1,
    tags=TAGS + ["summary"],
    doc_md="Results of the latest launch: calendars, fetch time and DAG run time for every DAG.",
    default_args={"retries": 0},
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
    report = PythonOperator(task_id="summary", python_callable=summarize)
    wait >> report
globals()[summary_dag.dag_id] = summary_dag
