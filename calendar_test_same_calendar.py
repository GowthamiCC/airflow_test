"""
Airflow DAG file - SAME run calendar, 10 DAGs in parallel, in 2 sets.

Set 1 - WITHOUT time:  10 identical DAGs
    CustomCalendarTimetables(run_calendar=RUN_CALENDAR, exclude_calendar=EXCLUDE_CALENDAR)
    -> cal_samecal_notime_<TEST_ID>_001 ... _010   + summary cal_samecal_notime_<TEST_ID>_summary

Set 2 - WITH time:     10 DAGs, same calendars, each with a different cron time
    CustomCalendarTimetables(run_calendar=..., exclude_calendar=..., cron=<time>)
    -> cal_samecal_time_<TEST_ID>_001 ... _010     + summary cal_samecal_time_<TEST_ID>_summary

All 20 test DAGs + 2 summaries run once, immediately after deploy, in parallel.
Change TEST_ID to run again. Needs calendar_load_test_common.py in the same folder.
"""
from calendar_load_test_common import build_scenario, make_combos, make_calendar_cron_combos

TEST_ID = "v1"
NUM_DAGS = 10
HOLD_SECONDS = 60        # 10 pods start within ~30-60 s, so 60 s keeps them overlapping

# ---- the ONE calendar combination used by all 20 DAGs ----
RUN_CALENDAR = "prf_nyse_business_next_day"
EXCLUDE_CALENDAR = "nyse_holidays"     # set to None to test the run calendar alone

CRON_KWARG = "cron"      # argument name in your timetable: CustomCalendarTimetables(cron=...)

# ---- Set 2: 10 different times (the calendar decides the DAYS, the cron gives the TIME) ----
TIMES = [
    "0 9 * * *",             # 09:00
    "30 9 * * *",            # 09:30
    "0 11,19 * * *",         # 11:00 and 19:00
    "15 12 * * *",           # 12:15
    "0 17 * * *",            # 17:00
    "45 17 * * *",           # 17:45
    "*/30 9-16 * * *",       # every 30 min 09:00-16:30
    "0 20 * * *",            # 20:00
    "45 23 * * *",           # 23:45 (edge of the day)
    "0 0 * * *",             # midnight
]

excl = [EXCLUDE_CALENDAR] if EXCLUDE_CALENDAR else None

# Set 1 - same calendar, no time: 10 identical DAGs
build_scenario(
    scenario="samecal_notime",
    test_id=TEST_ID,
    combos=make_combos(NUM_DAGS, run_calendars=[RUN_CALENDAR], exclude_calendars=excl),
    hold_seconds=HOLD_SECONDS,
    target_globals=globals(),
    label="DB FETCH",
)

# Set 2 - same calendar, different times: one DAG per time
build_scenario(
    scenario="samecal_time",
    test_id=TEST_ID,
    combos=make_calendar_cron_combos([RUN_CALENDAR], TIMES, exclude_calendars=excl,
                                     num_dags=NUM_DAGS, all_combinations=True, cron_kwarg=CRON_KWARG),
    hold_seconds=HOLD_SECONDS,
    target_globals=globals(),
    label="DB FETCH",
)
