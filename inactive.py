from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from custom_calendar_timetable import CustomCalendarTimetable

with DAG(
    dag_id="zz_test_inactive_calendar_dag",
    schedule=CustomCalendarTimetable(run_calendar="zz_test_inactive_run"),
    catchup=False,
):
    EmptyOperator(task_id="noop")
