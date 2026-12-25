"""
CRASH VICTIMS  -  two healthy DAGs that show an empty calendar stops OTHER DAGs too   (plugin NOT changed)

Use together with calendar_crash_demo.py (the DAG on the EMPTY calendar).

  DAG                                what it is
  crash_victim_cron_every_2_min      plain cron, NOT the calendar plugin. Runs every 2 minutes.
  crash_victim_good_calendar         calendar plugin with a GOOD calendar (cal_B), every 2 minutes on its dates.

HOW TO SHOW IT
  1. Deploy ONLY this file. Wait ~6 minutes: both DAGs get a green run every 2 minutes
     (crash_victim_good_calendar only if GOOD_CALENDAR has today's date). Screenshot = BEFORE.
  2. Deploy calendar_crash_demo.py (empty calendar).
  3. Watch: the scheduler crashes and restarts again and again. Both DAGs here stop getting runs, or their new
     runs / triggered runs stay Queued - although nothing is wrong with them. Screenshot = DURING.
  4. Remove calendar_crash_demo.py (or pause it), delete the scheduler pod. Both DAGs run again. Screenshot = AFTER.

Each task prints the time it really ran, so gaps are easy to see in the run list.
"""
from datetime import datetime, timezone

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

from custom_calendar_timetable import CustomCalendarTimetable

# ====================== FILL IN HERE ======================
GOOD_CALENDAR = ""      # a REAL calendar that HAS dates, ideally including today (e.g. a 7-day calendar)
# ==========================================================

START_DATE = datetime(2026, 12, 1, tzinfo=timezone.utc)


def i_ran(**context):
    now = datetime.now(timezone.utc)
    print("█" * 80)
    print(f"██  {context['dag'].dag_id} RAN at {now:%Y-%m-%d %H:%M:%S} UTC   (run: {context['run_id']})")
    print("██  If you see gaps between these times, the scheduler was down - not this DAG.")
    print("█" * 80)


with DAG(
    dag_id="crash_victim_cron_every_2_min",
    schedule="*/2 * * * *",
    start_date=START_DATE,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["calendar-test", "crash-demo"],
    doc_md=__doc__,
) as cron_dag:
    PythonOperator(task_id="i_ran", python_callable=i_ran)


if GOOD_CALENDAR.strip():
    with DAG(
        dag_id="crash_victim_good_calendar",
        schedule=CustomCalendarTimetable(run_calendar=GOOD_CALENDAR.strip(), cron="*/2 * * * *"),
        start_date=START_DATE,
        catchup=False,
        is_paused_upon_creation=False,
        max_active_runs=1,
        tags=["calendar-test", "crash-demo"],
        doc_md=__doc__,
    ) as calendar_dag:
        PythonOperator(task_id="i_ran", python_callable=i_ran)
