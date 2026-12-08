"""
Airflow DAG file - Scenario 6: CRON, WEEKDAY + TIME ONLY (no calendars, no dates).

Every cron has the form   minute hour * * day-of-week
Each test DAG uses
    CustomCalendarTimetables(cron="<expression>")
plus one summary DAG:
    cal_cron_day_time_<TEST_ID>_001 ... _<N>   and   cal_cron_day_time_<TEST_ID>_summary
They all run once, immediately after deploy. Change TEST_ID to run again.
Needs calendar_load_test_common.py in the same folder.

For each DAG the log shows:
  * CALC TIME  - how long the timetable took to work out the next run
  * CRON CHECK - the next run must be EXACTLY what the cron expression gives
                 (checked in UTC; if every DAG is off by the same hours it is a timezone setting)

Day-of-week numbers: 0 or 7 = Sunday, 1 = Monday, 2 = Tuesday, 3 = Wednesday,
                     4 = Thursday, 5 = Friday, 6 = Saturday
"""
from calendar_load_test_common import build_scenario, make_cron_combos

SCENARIO = "cron_day_time"
TEST_ID = "v1"
NUM_DAGS = None          # None = one DAG per cron expression
HOLD_SECONDS = 120
CRON_KWARG = "cron"      # argument name in your timetable: CustomCalendarTimetables(cron=...)
EXTRA_TIMETABLE_KWARGS = {}   # NO calendar names here. Only e.g. {"timezone": "America/New_York"}

# ---- FILL IN / EDIT: weekday + time combinations only ----
CRONS = [
    # --- basic day + time ---
    "0 17 * * 3",            # Wednesday 17:00
    "0 11,19 * * 1,2,5",     # Mon, Tue, Fri at 11:00 and 19:00
    "30 9 * * 1-5",          # Mon-Fri 09:30
    "45 17 * * 4",           # Thursday 17:45

    # --- edges of the day / week ---
    "0 0 * * 0",             # Sunday 00:00 (start of the week, midnight)
    "5 0 * * 1",             # Monday 00:05 (just after midnight)
    "59 23 * * 6",           # Saturday 23:59 (last minute before Sunday)
    "58,59 23 * * 0",        # Sunday 23:58 and 23:59 (last minutes of the week)
    "0 23 * * 5-6",          # Friday and Saturday 23:00

    # --- same day written differently (results must agree) ---
    "0 0 * * 7",             # Sunday written as 7 instead of 0
    "1 1 * * 1-7",           # every day, range ending in 7 (=Sunday)
    "0 13 * * 0-6",          # every day, range 0-6
    "0 9 * * MON-FRI",       # names instead of numbers
    "0 18 * * SAT,SUN",      # weekend, by name

    # --- several times a day ---
    "15,45 6-8 * * 2,4",     # Tue and Thu: 06:15, 06:45, 07:15 ... 08:45
    "*/20 22-23 * * 5",      # Friday every 20 min, 22:00 - 23:40 (late night)
    "0 */4 * * 6,0",         # weekends every 4 hours (00, 04, 08, 12, 16, 20)
    "*/10 * * * 3",          # every 10 minutes all Wednesday (144 runs that day)
    "0 8,12,16,20 * * 2-4",  # Tue-Thu four times a day

    # --- tricky ranges, steps and lists ---
    "0 12 * * 1-3,5",        # Mon-Wed and Fri at noon (skips Thursday) - range + list mixed
    "30 4-20/8 * * 1-5",     # weekdays 04:30, 12:30, 20:30 - step inside an hour range
    "0 0-23/6 * * 2",        # Tuesday every 6 hours: 00, 06, 12, 18
    "0 1 * * 1/2",           # step in day-of-week: Mon, Wed, Fri (1, 3, 5)
    "30 2 * * 0",            # Sunday 02:30 - DST trap if you set a US/EU timezone
                             #   (that time does not exist on the spring-forward Sunday)

    # --- non-standard (croniter extension) - may be rejected by your timetable ---
    "0 10 * * 1#2",          # SECOND Monday of the month 10:00
]

build_scenario(
    scenario=SCENARIO,
    test_id=TEST_ID,
    combos=make_cron_combos(CRONS, num_dags=NUM_DAGS, extra_kwargs=EXTRA_TIMETABLE_KWARGS,
                            cron_kwarg=CRON_KWARG),
    hold_seconds=HOLD_SECONDS,
    target_globals=globals(),
    label="CALC TIME",       # no calendar -> no DB read; this is timetable calculation time
)
