# Calendar plugin tests

Test DAGs for `CustomCalendarTimetable` (`plugins/custom_calendar_timetable.py`), Airflow 3.0.
None of these tests change the plugin code.

Copy the files in `dags/` into the Airflow dags folder and fill in the calendar names at the
top of each file. Each DAG runs once after deploy; click **Trigger** to run it again.

## Caching tests

Every case of the caching test strategy (A1 to F2) is covered by one of these DAGs.
`calendar_cache_check` is the one to use for hands-on testing: edit the cache yourself, then run it.

| File | DAG to open | Strategy cases | What it tests |
| --- | --- | --- | --- |
| `dags/calendar_cache_test.py` | `calendar_cache_test` | A1, A2, A3 | Forced DB fetch vs Variable vs RAM, per calendar combination; affects only this DAG |
| `dags/calendar_ram_backoff_test.py` | `calendar_ram_backoff_test` | B1, B2, D5, D6 | RAM cache expiry, Variable expiry, 60-minute back-off |
| `dags/calendar_cache_failure_test.py` | `calendar_cache_failure_test` | C2, D1-D4, E1-E5 | One DB call under load, lock busy, DB unreachable, 0 rows over a good cache, invalid cache data, key collision |
| `dags/calendar_cache_check.py` | `calendar_cache_check` | A1-A3, B2, B3, E1-E4, F1, F2 (manual) | You change the cache Variable or the calendar data, then trigger it: shows the cache before, the path the plugin took, the cache after, and whether that was right. No credentials, nothing forced |
| `dags/calendar_cache_inspect.py` | `calendar_cache_inspect` | A4, B3, B4, C3, F1, F2 | Read-only: cache keys, age, TTL in effect, cache vs DB difference, DB call count; run before and after the manual step |
| `dags/calendar_test_1000.py` | Trigger `calendar_test_launch`, results in `calendar_test_summary` | C1 | Load: 10 to 1000 DAGs in parallel, fetch time and run time per DAG |

## Other plugin tests

| File | DAG to open | What it tests |
| --- | --- | --- |
| `dags/calendar_plugin_test.py` | `calendar_plugin_test` | Functional: run only, run + exclude, unknown calendars, input edge cases, serialize/deserialize |
| `dags/calendar_plugin_dag_test.py` | `calendar_sched_test_01_...`, `calendar_sched_test_02_...` | End to end: real runs created by the scheduler |
| `dags/calendar_test_missing_calendar.py` | `cal_missingcal_v1` | A calendar name that does not exist in the DB |

## Test strategy

`docs/calendar_caching_test_strategy.md`: test cases A to F, setup, expected results, pass
criteria, known risks and execution order.

The earlier load-test files (`calendar_load_test_common.py` and the `calendar_test_*` scenario
files) stay in the repository root.
