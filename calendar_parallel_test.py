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
TEST_ID = "v4"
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
