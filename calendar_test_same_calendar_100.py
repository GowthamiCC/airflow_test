"""
Airflow DAG file - 100 DAGs with the SAME calendar combination, all in parallel.

Every test DAG uses exactly the same timetable settings:
    CustomCalendarTimetables(run_calendar=RUN_CALENDAR)
    (+ exclude_calendar and/or cron only if you fill EXCLUDE_CALENDAR / CRON below)

DAG ids:
    cal_samecal100_<TEST_ID>_001 ... _100    and    cal_samecal100_<TEST_ID>_summary
All of them run once, immediately after deploy. Change TEST_ID to run again.
Needs calendar_load_test_common.py in the same folder.

What to look at in the summary:
  * DB FETCH min/avg/p95/max - does the calendar load slow down with 100 at once?
  * next_run_after           - all 100 must show the SAME next run
  * peak running together    - how many of the 100 were really running at the same time
"""
from calendar_load_test_common import build_scenario

TEST_ID = "v1"
NUM_DAGS = 100
HOLD_SECONDS = 150            # keeps the 100 DAGs overlapping while pods start
SUMMARY_MAX_WAIT_SECONDS = 2700   # summary waits up to 45 min for all 100 results

# ---- the ONE combination used by all 100 DAGs ----
RUN_CALENDAR = "prf_nyse_business_next_day"
EXCLUDE_CALENDAR = None       # e.g. "nyse_holidays" - leave None for run calendar only
CRON = None                   # e.g. "0 17 * * *"    - leave None for no time (default 00:00 UTC)
CRON_KWARG = "cron"           # argument name in your timetable for the time

settings = {"run_calendar": RUN_CALENDAR}
if EXCLUDE_CALENDAR:
    settings["exclude_calendar"] = EXCLUDE_CALENDAR
if CRON:
    settings[CRON_KWARG] = CRON

build_scenario(
    scenario="samecal100",
    test_id=TEST_ID,
    combos=[dict(settings) for _ in range(NUM_DAGS)],
    hold_seconds=HOLD_SECONDS,
    target_globals=globals(),
    label="DB FETCH",
    max_wait_seconds=SUMMARY_MAX_WAIT_SECONDS,
)
