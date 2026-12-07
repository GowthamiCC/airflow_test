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
SUMMARY_WAIT_SECONDS = SLEEP_SECONDS + 180   # pod start (~30s) + hold + margin
DEFAULT_TARGET_RUN_ID = f"scheduled__{START_DATE.isoformat()}"


def summarize(**context):
    from airflow.sdk import Param  # noqa: F401  (keeps import errors visible early)

    run_id = context["params"].get("target_run_id") or DEFAULT_TARGET_RUN_ID
    wait = int(context["params"].get("wait_seconds", SUMMARY_WAIT_SECONDS))
    log.info(f"[CAL-SUMMARY] waiting {wait}s for the {NUM_DAGS} test runs to finish ...")
    time.sleep(wait)

    ti = context["ti"]
    rows, missing = [], []
    for i in range(1, NUM_DAGS + 1):
        dag_id = f"{DAG_PREFIX}_{i:02d}"
        res = ti.xcom_pull(dag_id=dag_id, task_ids="probe", key="return_value", run_id=run_id)
        if res:
            rows.append((dag_id, res))
        else:
            missing.append(dag_id)

    header = (f"{'dag_id':<34} {'started_utc':<30} {'finished_utc':<30} "
              f"{'start_lag_s':>11} {'db_fetch_s':>10} {'run_s':>7} error")
    lines = [header, "-" * len(header)]
    for dag_id, r in rows:
        lines.append(
            f"{dag_id:<34} {str(r.get('started_utc')):<30} {str(r.get('finished_utc')):<30} "
            f"{str(r.get('start_lag_sec')):>11} {str(r.get('calendar_fetch_total_sec')):>10} "
            f"{str(r.get('duration_sec')):>7} {r.get('calendar_error') or ''}"
        )
    for dag_id in missing:
        lines.append(f"{dag_id:<34} NOT FINISHED / NO RESULT (run_id={run_id})")

    summary = {"run_id": run_id, "dags_reported": len(rows), "dags_missing": missing}
    if rows:
        starts = [datetime.fromisoformat(r["started_utc"]) for _, r in rows]
        ends = [datetime.fromisoformat(r["finished_utc"]) for _, r in rows if r.get("finished_utc")]
        fetch = [r["calendar_fetch_total_sec"] for _, r in rows
                 if r.get("calendar_fetch_total_sec") is not None]
        lags = [r["start_lag_sec"] for _, r in rows if r.get("start_lag_sec") is not None]
        summary.update({
            "first_start_utc": min(starts).isoformat(timespec="milliseconds"),
            "last_start_utc": max(starts).isoformat(timespec="milliseconds"),
            "start_spread_sec": round((max(starts) - min(starts)).total_seconds(), 2),
            # all ran together if the last one started before the first one ended
            "all_overlapped": bool(ends) and max(starts) < min(ends),
            "db_fetch_min_sec": min(fetch) if fetch else None,
            "db_fetch_max_sec": max(fetch) if fetch else None,
            "db_fetch_avg_sec": round(sum(fetch) / len(fetch), 3) if fetch else None,
            "start_lag_avg_sec": round(sum(lags) / len(lags), 2) if lags else None,
            "fetch_errors": sum(1 for _, r in rows if r.get("calendar_error")),
        })

    lines.append("")
    for k, v in summary.items():
        lines.append(f"{k:<20} {v}")

    # ---- coloured banner: the log viewer colours WARNING yellow and ERROR red ----
    passed = (
        not missing
        and summary.get("all_overlapped") is True
        and summary.get("fetch_errors", 0) == 0
    )
    status = "PASS" if passed else "CHECK"
    emit = log.warning if passed else log.error
    bar = "█" * 90
    banner = [
        bar,
        f"██   CALENDAR PARALLEL TEST {TEST_ID.upper()}  ->  {status}",
        f"██   DAGs reported: {len(rows)}/{NUM_DAGS}   all ran together: {summary.get('all_overlapped')}"
        f"   start spread: {summary.get('start_spread_sec')} s",
        f"██   DB fetch  min/avg/max: {summary.get('db_fetch_min_sec')} / "
        f"{summary.get('db_fetch_avg_sec')} / {summary.get('db_fetch_max_sec')} s"
        f"   fetch errors: {summary.get('fetch_errors')}",
        f"██   calendar: {RUN_CALENDAR} excluding {EXCLUDE_CALENDAR}",
        bar,
    ]
    for line in banner:          # one line per record so every line gets the colour
        emit(line)

    # ---- DB FETCH TIME block: highlighted, one line per DAG, in milliseconds ----
    def to_ms(v):
        return "n/a" if v is None else f"{round(v * 1000)} ms"

    log.warning("▓" * 70)
    log.warning("▓▓  DB FETCH TIME (calendar load from DB, per DAG, all running in parallel)")
    log.warning("▓" * 70)
    for dag_id, r in rows:
        if r.get("calendar_error"):
            log.error(f"▓▓  {dag_id:<34}  FAILED: {r['calendar_error']}")
        else:
            log.warning(f"▓▓  {dag_id:<34}  {to_ms(r.get('calendar_fetch_total_sec')):>8}")
    for dag_id in missing:
        log.error(f"▓▓  {dag_id:<34}  no result")
    log.warning("▓" * 70)
    log.warning(f"▓▓  MIN {to_ms(summary.get('db_fetch_min_sec'))}   "
                f"AVG {to_ms(summary.get('db_fetch_avg_sec'))}   "
                f"MAX {to_ms(summary.get('db_fetch_max_sec'))}")
    log.warning("▓" * 70)

    log.info("[CAL-SUMMARY] details\n" + "\n".join(lines))

    for line in banner:          # repeat at the bottom so it's visible either way
        emit(line)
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
            "wait_seconds": Param(SUMMARY_WAIT_SECONDS, type="integer", minimum=0),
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
