"""
EMPTY CALENDAR - NORMAL FLOW   (a normal DAG scheduled by the calendar plugin, plugin NOT changed)

DAG name to search:  calendar_crash_demo

A normal DAG, exactly like a real one: schedule = CustomCalendarTimetable(run_calendar=EMPTY_CALENDAR).
The calendar has no dates, so you see what the plugin really does in the scheduler.
Deploy it and watch. It starts unpaused.

!!! While this DAG is active, the scheduler crashes and NO DAG in this Airflow gets scheduled. !!!

To stop it: delete this file (or pause the DAG in the UI), then delete the scheduler pod.
"""
from datetime import datetime, timezone

from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator

from custom_calendar_timetable import CustomCalendarTimetable

# ====================== FILL IN HERE ======================
EMPTY_CALENDAR = "zz_cachetest_no_such_calendar"     # GET_RUN_DATES must return 0 rows for it
# ==========================================================

with DAG(
    dag_id="calendar_crash_demo",
    schedule=CustomCalendarTimetable(run_calendar=EMPTY_CALENDAR),
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    is_paused_upon_creation=False,
    tags=["calendar-test", "crash-demo"],
    doc_md=__doc__,
) as dag:
    EmptyOperator(task_id="would_run_if_calendar_had_dates")
