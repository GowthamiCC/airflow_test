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
import socket
import time

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

from custom_calendar_timetable import CustomCalendarTimetables

# ---------------- test settings ----------------
RUN_CALENDAR = "MY_RUN_CALENDAR"          # <- your run calendar name
EXCLUDE_CALENDAR = "MY_EXCLUDE_CALENDAR"  # <- your exclude calendar name (or None)
NUM_DAGS = 10
SLEEP_SECONDS = 60                        # long enough to see overlap

# Run-on-deploy settings:
# - DAG_PREFIX: change it (e.g. _v2, _v3) for each new test so Airflow sees brand-new
#   DAGs; is_paused_upon_creation only applies to DAGs it has never seen before.
# - START_DATE: set it just BEFORE the most recent past date in RUN_CALENDAR.
#   With CATCHUP=True the scheduler then creates exactly that one missed run
#   right after deploy, computed by your calendar.
#   Too far back = one run per missed calendar date for each of the 10 DAGs.
DAG_PREFIX = "calendar_parallel_test_v2"
START_DATE = datetime(2026, 12, 6, tzinfo=timezone.utc)
CATCHUP = True
# -----------------------------------------------


def make_timetable():
    # A new instance per DAG, exactly like real DAGs would do.
    return CustomCalendarTimetables(
        run_calendar=RUN_CALENDAR,
        exclude_calendar=EXCLUDE_CALENDAR,
    )


def probe(dag_index: int, **context):
    started = datetime.now(timezone.utc)
    dag_run = context.get("dag_run")
    # When the calendar said this run should start (Airflow 3: run_after)
    scheduled_for = getattr(dag_run, "run_after", None) or context.get("data_interval_end")
    queued_at = getattr(dag_run, "queued_at", None)

    lag = (started - scheduled_for).total_seconds() if scheduled_for else None
    print(
        f"[CAL-TEST] dag={dag_index:02d} "
        f"run_id={context.get('run_id')} "
        f"scheduled_for={scheduled_for} queued_at={queued_at} "
        f"started_utc={started.isoformat(timespec='milliseconds')} "
        f"start_lag_sec={lag if lag is None else round(lag, 2)} "
        f"host={socket.gethostname()}"
    )

    time.sleep(SLEEP_SECONDS)  # <- replace with real work if you want to time it

    finished = datetime.now(timezone.utc)
    print(
        f"[CAL-TEST] dag={dag_index:02d} "
        f"finished_utc={finished.isoformat(timespec='milliseconds')} "
        f"duration_sec={round((finished - started).total_seconds(), 2)}"
    )


for i in range(1, NUM_DAGS + 1):
    dag_id = f"{DAG_PREFIX}_{i:02d}"
    with DAG(
        dag_id=dag_id,
        schedule=make_timetable(),
        start_date=START_DATE,
        catchup=CATCHUP,             # True + recent START_DATE = run right after deploy
        is_paused_upon_creation=False,  # start unpaused, no manual unpause needed
        max_active_runs=1,
        tags=["calendar-test", f"run:{RUN_CALENDAR}", f"excl:{EXCLUDE_CALENDAR}"],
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
