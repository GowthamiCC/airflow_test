"""
Airflow 3.0 - Parallel calendar test.

10 DAGs all using the SAME CustomCalendarTimetables(run_calendar, exclude_calendar)
combination, so they are all due at the same moment. Each task logs its start
time and sleeps, so you can see how many really ran in parallel.

Put this file in your dags/ folder.
Change RUN_CALENDAR / EXCLUDE_CALENDAR to the combination you want to test.

Quick dry-run of the calendar (no scheduler needed):
    python calendar_parallel_test.py
"""
from datetime import datetime, timedelta, timezone
import logging
import socket
import time

# Log through the task logger instead of print(): print output was being
# captured twice (stdout + log handler), which duplicated every [CAL-TEST] line.
log = logging.getLogger("airflow.task")

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

from custom_calendar_timetable import CustomCalendarTimetables

# ---------------- test settings ----------------
RUN_CALENDAR = "prf_nyse_business_next_day"   # <- your run calendar name
EXCLUDE_CALENDAR = "nyse_holidays"            # <- your exclude calendar name (or None)
NUM_DAGS = 10
SLEEP_SECONDS = 60                        # long enough to see overlap

# Run-on-deploy settings:
# - DAG_PREFIX: change it (e.g. _v2, _v3) for each new test so Airflow sees brand-new
#   DAGs; is_paused_upon_creation only applies to DAGs it has never seen before.
# - START_DATE: set it just BEFORE the most recent past date in RUN_CALENDAR.
#   With CATCHUP=True the scheduler then creates exactly that one missed run
#   right after deploy, computed by your calendar.
#   Too far back = one run per missed calendar date for each of the 10 DAGs.
START_DATE = datetime(2026, 12, 6, tzinfo=timezone.utc)
CATCHUP = True

# RUN_MODE:
#   "now"      -> each DAG runs ONCE as soon as it is deployed (schedule="@once").
#                 The calendar is still exercised: every task fetches and times it.
#   "calendar" -> DAGs are scheduled by CustomCalendarTimetables (real schedule).
# TEST_ID: change it for every new deploy/test (v3, v4, ...). Airflow runs an
#   @once DAG only once per DAG name, so a new name = a new immediate run.
RUN_MODE = "now"
TEST_ID = "v6"
DAG_PREFIX = f"calendar_parallel_test_{TEST_ID}"
# -----------------------------------------------


def make_timetable():
    # A new instance per DAG, exactly like real DAGs would do.
    return CustomCalendarTimetables(
        run_calendar=RUN_CALENDAR,
        exclude_calendar=EXCLUDE_CALENDAR,
    )


def time_calendar_fetch():
    """Load the calendar the same way the scheduler does and time each part.

    init_sec: building CustomCalendarTimetables (DB fetch if it loads in __init__)
    next_sec: next_dagrun_info() (DB fetch if it loads lazily / per call)
    One of the two will contain your DB fetch time, depending on your class.
    """
    from airflow.timetables.base import TimeRestriction

    t0 = time.perf_counter()
    tt = make_timetable()
    t1 = time.perf_counter()
    info = tt.next_dagrun_info(
        last_automated_data_interval=None,
        restriction=TimeRestriction(
            earliest=datetime.now(timezone.utc), latest=None, catchup=False
        ),
    )
    t2 = time.perf_counter()
    return {
        "init_sec": round(t1 - t0, 3),
        "next_sec": round(t2 - t1, 3),
        "total_fetch_sec": round(t2 - t0, 3),
        "next_run_after": str(info.run_after) if info else None,
    }


def probe(dag_index: int, **context):
    started = datetime.now(timezone.utc)

    # ---- time the calendar DB fetch (10 pods do this at the same moment) ----
    fetch_started = datetime.now(timezone.utc)
    try:
        fetch = time_calendar_fetch()
        fetch["error"] = None
    except Exception as exc:  # report it instead of hiding it
        fetch = {"init_sec": None, "next_sec": None, "total_fetch_sec": None,
                 "next_run_after": None, "error": repr(exc)}
    log.info(
        f"[CAL-TEST] dag={dag_index:02d} "
        f"fetch_started_utc={fetch_started.isoformat(timespec='milliseconds')} "
        f"calendar_init_sec={fetch['init_sec']} "
        f"calendar_next_sec={fetch['next_sec']} "
        f"calendar_fetch_total_sec={fetch['total_fetch_sec']} "
        f"next_run_after={fetch['next_run_after']} error={fetch['error']}"
    )
    # Highlighted (yellow = WARNING level in the log viewer) DB fetch line.
    if fetch["error"]:
        log.error(f"██ DB FETCH FAILED  dag={dag_index:02d}  error={fetch['error']} ██")
    else:
        ms = round(fetch["total_fetch_sec"] * 1000)
        log.warning("█" * 70)
        log.warning(f"██  DB FETCH TIME  dag={dag_index:02d}:  {ms} ms  "
                    f"({fetch['total_fetch_sec']} s)   calendar={RUN_CALENDAR}")
        log.warning("█" * 70)
    dag_run = context.get("dag_run")
    queued_at = getattr(dag_run, "queued_at", None)
    if RUN_MODE == "now":
        # @once runs are dated START_DATE, so measure from when the run was
        # actually created/started instead of from that old date.
        scheduled_for = queued_at or getattr(dag_run, "start_date", None)
    else:
        # When the calendar said this run should start (Airflow 3: run_after)
        scheduled_for = getattr(dag_run, "run_after", None) or context.get("data_interval_end")

    lag = (started - scheduled_for).total_seconds() if scheduled_for else None
    log.info(
        f"[CAL-TEST] dag={dag_index:02d} "
        f"run_id={context.get('run_id')} "
        f"scheduled_for={scheduled_for} queued_at={queued_at} "
        f"started_utc={started.isoformat(timespec='milliseconds')} "
        f"start_lag_sec={lag if lag is None else round(lag, 2)} "
        f"host={socket.gethostname()}"
    )

    time.sleep(SLEEP_SECONDS)  # <- replace with real work if you want to time it

    finished = datetime.now(timezone.utc)
    log.info(
        f"[CAL-TEST] dag={dag_index:02d} "
        f"finished_utc={finished.isoformat(timespec='milliseconds')} "
        f"duration_sec={round((finished - started).total_seconds(), 2)}"
    )

    # Returned value is stored as XCom -> one SQL query shows all 10 DAGs.
    return {
        "dag": dag_index,
        "started_utc": started.isoformat(timespec="milliseconds"),
        "finished_utc": finished.isoformat(timespec="milliseconds"),
        "start_lag_sec": None if lag is None else round(lag, 2),
        "calendar_init_sec": fetch["init_sec"],
        "calendar_next_sec": fetch["next_sec"],
        "calendar_fetch_total_sec": fetch["total_fetch_sec"],
        "calendar_error": fetch["error"],
        "duration_sec": round((finished - started).total_seconds(), 2),
        # total time for this DAG: DAG run start -> task finished
        "total_sec": None if scheduled_for is None
        else round((finished - scheduled_for).total_seconds(), 2),
    }


for i in range(1, NUM_DAGS + 1):
    dag_id = f"{DAG_PREFIX}_{i:02d}"
    with DAG(
        dag_id=dag_id,
        schedule="@once" if RUN_MODE == "now" else make_timetable(),
        start_date=START_DATE,
        catchup=CATCHUP,             # True + recent START_DATE = run right after deploy
        is_paused_upon_creation=False,  # start unpaused, no manual unpause needed
        max_active_runs=1,
        tags=["calendar-test", f"mode:{RUN_MODE}", f"test:{TEST_ID}",
              f"run:{RUN_CALENDAR}", f"excl:{EXCLUDE_CALENDAR}"],
        default_args={"retries": 0, "execution_timeout": timedelta(minutes=10)},
    ) as dag:
        PythonOperator(
            task_id="probe",
            python_callable=probe,
            op_kwargs={"dag_index": i},
        )
    globals()[dag_id] = dag


# ---------------- summary DAG: all 10 results in ONE log ----------------
# In "now" mode every test run has the same, predictable run_id, because the
# @once run is dated START_DATE. The summary DAG also runs @once on deploy,
# waits for the 10 runs to finish, then pulls each one's results.
SUMMARY_MAX_WAIT_SECONDS = 600      # give up after 10 min
SUMMARY_POLL_SECONDS = 10           # check for results every 10 s
FRESH_WINDOW_SECONDS = 300          # ignore results older than this (e.g. from a cleared/old run)
DEFAULT_TARGET_RUN_ID = f"scheduled__{START_DATE.isoformat()}"


def _collect(ti, run_id, not_before):
    """Return {dag_id: result} for test DAGs that have a fresh result."""
    found = {}
    for i in range(1, NUM_DAGS + 1):
        dag_id = f"{DAG_PREFIX}_{i:02d}"
        try:
            res = ti.xcom_pull(dag_id=dag_id, task_ids="probe", key="return_value", run_id=run_id)
        except Exception as exc:  # keep polling; report at the end
            log.info(f"[CAL-SUMMARY] could not read {dag_id}: {exc!r}")
            res = None
        if res and res.get("started_utc"):
            if datetime.fromisoformat(res["started_utc"]) >= not_before:
                found[dag_id] = res
    return found


def _total(r):
    if r.get("total_sec") is not None:
        return r["total_sec"]
    if r.get("start_lag_sec") is not None and r.get("duration_sec") is not None:
        return round(r["start_lag_sec"] + r["duration_sec"], 2)
    return None


def summarize(**context):
    run_id = context["params"].get("target_run_id") or DEFAULT_TARGET_RUN_ID
    max_wait = int(context["params"].get("max_wait_seconds", SUMMARY_MAX_WAIT_SECONDS))
    ti = context["ti"]
    t_start = datetime.now(timezone.utc)
    not_before = t_start - timedelta(seconds=FRESH_WINDOW_SECONDS)

    # Poll until all 10 have reported (finishes right after the last one).
    while True:
        found = _collect(ti, run_id, not_before)
        waited = (datetime.now(timezone.utc) - t_start).total_seconds()
        log.info(f"[CAL-SUMMARY] {len(found)}/{NUM_DAGS} DAGs finished (waited {int(waited)}s)")
        if len(found) == NUM_DAGS or waited >= max_wait:
            break
        time.sleep(SUMMARY_POLL_SECONDS)

    all_ids = [f"{DAG_PREFIX}_{i:02d}" for i in range(1, NUM_DAGS + 1)]
    rows = [(d, found[d]) for d in all_ids if d in found]
    missing = [d for d in all_ids if d not in found]

    summary = {"run_id": run_id, "dags_reported": len(rows), "dags_missing": missing}
    if rows:
        starts = [datetime.fromisoformat(r["started_utc"]) for _, r in rows]
        ends = [datetime.fromisoformat(r["finished_utc"]) for _, r in rows if r.get("finished_utc")]
        fetch = [r["calendar_fetch_total_sec"] for _, r in rows
                 if r.get("calendar_fetch_total_sec") is not None]
        lags = [r["start_lag_sec"] for _, r in rows if r.get("start_lag_sec") is not None]
        totals = [t for t in (_total(r) for _, r in rows) if t is not None]
        summary.update({
            "first_start_utc": min(starts).isoformat(timespec="milliseconds"),
            "last_start_utc": max(starts).isoformat(timespec="milliseconds"),
            "start_spread_sec": round((max(starts) - min(starts)).total_seconds(), 2),
            # all ran together if the last one started before the first one ended
            "all_overlapped": bool(ends) and max(starts) < min(ends),
            "db_fetch_min_sec": round(min(fetch), 3) if fetch else None,
            "db_fetch_max_sec": round(max(fetch), 3) if fetch else None,
            "db_fetch_avg_sec": round(sum(fetch) / len(fetch), 3) if fetch else None,
            "start_lag_avg_sec": round(sum(lags) / len(lags), 2) if lags else None,
            "total_min_sec": min(totals) if totals else None,
            "total_avg_sec": round(sum(totals) / len(totals), 2) if totals else None,
            "total_max_sec": max(totals) if totals else None,
            "fetch_errors": sum(1 for _, r in rows if r.get("calendar_error")),
        })

    # ---- plain (not highlighted) details ----
    header = (f"{'dag_id':<34} {'started_utc':<30} {'finished_utc':<30} "
              f"{'start_lag_s':>11} {'run_s':>7} {'total_s':>8}")
    lines = [header, "-" * len(header)]
    for dag_id, r in rows:
        lines.append(
            f"{dag_id:<34} {str(r.get('started_utc')):<30} {str(r.get('finished_utc')):<30} "
            f"{str(r.get('start_lag_sec')):>11} {str(r.get('duration_sec')):>7} {str(_total(r)):>8}"
        )
    for dag_id in missing:
        lines.append(f"{dag_id:<34} NOT FINISHED / NO RESULT (run_id={run_id})")
    lines.append("")
    for k, v in summary.items():
        if not k.startswith("db_fetch"):
            lines.append(f"{k:<20} {v}")
    log.info("[CAL-SUMMARY] details\n" + "\n".join(lines))

    # ---- the ONLY highlighted part: DB fetch time (yellow; red line = failed) ----
    def to_ms(v):
        return "n/a" if v is None else f"{round(v * 1000)} ms"

    bar = "█" * 70
    log.warning(bar)
    log.warning(f"██  DB FETCH TIME  -  {RUN_CALENDAR} excluding {EXCLUDE_CALENDAR}")
    log.warning(f"██  {len(rows)}/{NUM_DAGS} DAGs fetched in parallel")
    log.warning(bar)
    for dag_id, r in rows:
        if r.get("calendar_error"):
            log.error(f"██  {dag_id:<34}  FAILED: {r['calendar_error']}")
        else:
            log.warning(f"██  {dag_id:<34}  {to_ms(r.get('calendar_fetch_total_sec')):>8}")
    for dag_id in missing:
        log.error(f"██  {dag_id:<34}  no result")
    log.warning(bar)
    log.warning(f"██  MIN {to_ms(summary.get('db_fetch_min_sec'))}    "
                f"AVG {to_ms(summary.get('db_fetch_avg_sec'))}    "
                f"MAX {to_ms(summary.get('db_fetch_max_sec'))}")
    log.warning(bar)
    return summary


if RUN_MODE == "now":
    from airflow.sdk import Param

    summary_dag_id = f"{DAG_PREFIX}_summary"
    with DAG(
        dag_id=summary_dag_id,
        schedule="@once",
        start_date=START_DATE,
        catchup=CATCHUP,
        is_paused_upon_creation=False,
        max_active_runs=1,
        tags=["calendar-test", "summary", f"test:{TEST_ID}"],
        params={
            # Re-trigger manually with other values if needed.
            "target_run_id": Param(DEFAULT_TARGET_RUN_ID, type="string"),
            "max_wait_seconds": Param(SUMMARY_MAX_WAIT_SECONDS, type="integer", minimum=0),
        },
        default_args={"retries": 0, "execution_timeout": timedelta(minutes=15)},
    ) as summary_dag:
        PythonOperator(task_id="summary", python_callable=summarize)
    globals()[summary_dag_id] = summary_dag


# ---------------- dry run: print the next dates the calendar produces ----------------
if __name__ == "__main__":
    from airflow.timetables.base import TimeRestriction

    print("calendar fetch timing:", time_calendar_fetch())

    tt = make_timetable()

    # 1) The scheduler stores the timetable serialized; make sure it round-trips.
    tt2 = type(tt).deserialize(tt.serialize())
    print("serialize():", tt.serialize())
    print("round-trip same summary:", tt.summary == tt2.summary)

    # 2) Next 10 run dates, as the scheduler would compute them.
    restriction = TimeRestriction(earliest=START_DATE, latest=None, catchup=True)
    last = None
    for n in range(10):
        info = tt.next_dagrun_info(last_automated_data_interval=last, restriction=restriction)
        if info is None:
            print("no more runs")
            break
        print(f"{n+1:2d}. run_after={info.run_after}  interval={info.data_interval.start} -> {info.data_interval.end}")
        last = info.data_interval
