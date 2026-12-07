"""
Airflow DAG file - Scenario 5: RUN CALENDAR + CRON TIMES.

Each test DAG uses
    CustomCalendarTimetables(run_calendar="<calendar>", cron="<expression>")
(plus exclude_calendar if you fill EXCLUDE_CALENDARS), and one summary DAG is added:
    cal_calendar_cron_<TEST_ID>_001 ... _<N>   and   cal_calendar_cron_<TEST_ID>_summary
They all run once, immediately after deploy. Change TEST_ID to run again.
Needs calendar_load_test_common.py in the same folder.

How many DAGs:
    ALL_COMBINATIONS = True  -> every run calendar x every cron
                                (5 calendars x 10 crons = 50 DAGs)
    ALL_COMBINATIONS = False -> paired by position, the longer list sets the count
    NUM_DAGS = 50            -> force exactly 50 (cuts or repeats the list above)

For each DAG the log shows:
  * DB FETCH  - calendar load from DB + next-run calculation
  * CRON CHECK - the next run must be ON a time the cron allows. If the calendar
                 skipped days, it is marked "calendar moved" (that is expected).
"""
from calendar_load_test_common import build_scenario, make_calendar_cron_combos

SCENARIO = "calendar_cron"
TEST_ID = "v1"
ALL_COMBINATIONS = True
NUM_DAGS = 50            # None = exactly the combinations; 50 = cut/repeat to 50 DAGs
HOLD_SECONDS = 120
CRON_KWARG = "cron"      # argument name in your timetable: CustomCalendarTimetables(cron=...)
EXTRA_TIMETABLE_KWARGS = {}   # e.g. {"timezone": "America/New_York"}

# ---- FILL IN: run calendars (any number) ----
RUN_CALENDARS = [
    "prf_nyse_business_next_day",
    # "run_calendar_002",
    # "run_calendar_003",
    # "run_calendar_004",
    # "run_calendar_005",
]

# ---- OPTIONAL: exclude calendars, paired with RUN_CALENDARS by position (leave empty for none) ----
EXCLUDE_CALENDARS = [
    # "nyse_holidays",
]

# ---- FILL IN: cron times (any number). With a calendar, the cron gives the TIME(S)
#      and the calendar decides which DAYS are allowed. ----
CRONS = [
    "0 17 * * *",            # 17:00 on calendar days
    "0 11,19 * * *",         # 11:00 and 19:00 on calendar days
    "30 9 * * *",            # 09:30
    "*/30 9-16 * * *",       # every 30 min 09:00-16:30
    "45 23 * * *",           # 23:45 (late in the day - edge of day boundary)
    "0 0 * * *",             # midnight
    "0 17 * * 3",            # Wednesday 17:00 - only if Wednesday is a calendar day
    "0 11,19 * * 1,2,5",     # Mon/Tue/Fri 11:00 and 19:00 - calendar can still remove some
    "0 6 1,15 * *",          # 1st and 15th 06:00 - moves if those are not calendar days
    "0 18 L * *",            # last day of month 18:00 (croniter extension - may not be supported)
]

build_scenario(
    scenario=SCENARIO,
    test_id=TEST_ID,
    combos=make_calendar_cron_combos(
        RUN_CALENDARS, CRONS, exclude_calendars=EXCLUDE_CALENDARS, num_dags=NUM_DAGS,
        all_combinations=ALL_COMBINATIONS, extra_kwargs=EXTRA_TIMETABLE_KWARGS, cron_kwarg=CRON_KWARG,
    ),
    hold_seconds=HOLD_SECONDS,
    target_globals=globals(),
    label="DB FETCH",
)
