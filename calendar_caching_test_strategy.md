# Calendar plugin caching test strategy

Dec 23, 2026 · @gowthami

## Purpose and scope

This strategy proves that `CustomCalendarTimetable` serves calendar dates from its cache when it should, goes to the database only when it must, and never leaves a DAG without a next run because of a cache problem.

- **In scope:** the RAM cache, the Airflow Variable cache (`cached_dates_for_...`), the 24-hour expiry, the advisory lock, the 60-minute back-off, and how the plugin behaves when the lock, the database or the cached data is bad.
- **Out of scope:** schedule logic (`run_time`, `cron`, timezones, catchup) and the contents of the calendar tables, which have their own tests.
- **Constraint:** the plugin code is not changed. Every test drives the plugin from a test DAG, and changes only that DAG’s own process memory or test-only Variables.

## How the cache works

The plugin keeps two copies of each calendar’s dates and checks them before it calls `CALENDAR.GET_RUN_DATES`.

| Layer | Where it lives | Fresh for | Shared by | Removed when |
| --- | --- | --- | --- | --- |
| RAM cache (`_PROCESS_CACHE`) | Memory of one process (a scheduler process or a task pod) | Until `fetched_at` + TTL, at least 60 s | That process only | The process ends |
| Variable cache (`cached_dates_for_<run>[_<exclude>]`) | Airflow metadata DB | `fetched_at` + TTL (default 24 h) | Every process and pod | The DB returns 0 rows |
| Back-off (`_EMPTY_RESULT_BACKOFF`) | Memory of one process | 60 min after a 0-row result | That process only | The process ends |

The TTL is `cache_ttl_seconds` passed to the plugin, else the Variable `calendar_cache_ttl_seconds`, else `_DEFAULT_CACHE_TTL_SECONDS` (24 × 60 × 60). Run-only and run + exclude are different cache keys, so each combination is fetched and cached on its own.

On every call the plugin checks, in order:

1. **RAM cache:** fresh → use it.
2. **Back-off:** a 0-row result in the last 60 min → return no run.
3. **Variable:** fresh → use it and copy it to RAM. The plugin logs “Cache refreshed from variable” when it reads the Variable, before it checks the age.
4. **Advisory lock** (`pg_try_advisory_xact_lock`):
   - Lock busy → return the old dates if any, otherwise no run.
   - Lock taken → re-read the Variable; fresh → use it.
5. **Database:** logs “Invoking GET\_RUN\_DATES”, 30 s timeout.
   - Dates → save to the Variable and RAM.
   - 0 rows → delete the Variable, start the back-off, raise “No active data is available”.
   - Error → use the old dates if any, otherwise no run.

## Test approach

Each test puts the plugin in one known cache state, calls it exactly as the scheduler does, and checks which path it took from the plugin’s own log lines.

- **Call like the scheduler:** `next_dagrun_info(last_automated_data_interval=None, restriction=TimeRestriction(earliest=now, latest=None, catchup=False))`, timed with a high-resolution clock.
- **Prove the path from the plugin’s logs:** “Invoking GET\_RUN\_DATES” = database; “Cache refreshed from variable” = Variable; “Skipping GET\_RUN\_DATES” = back-off; “already in progress” = lock busy; none of these = RAM.
- **Set the state without changing the plugin:** clear or expire the test process’s own `_PROCESS_CACHE` entry, add or age its `_EMPTY_RESULT_BACKOFF` entry, pass `cache_ttl_seconds=1`, skip the Variable read for one call, or hold the advisory lock from a second connection.
- **Never disturb other DAGs:** the shared `cached_dates_for_...` Variables of real calendars are never deleted or overwritten with bad data. Bad-cache tests use dummy calendar names that do not exist in the calendar DB.
- **Check the outcome, not just the path:** the next run must match `GET_RUN_DATES`, and every path must return the same next run.
- **Run in a test environment first.** Tests that change shared settings (the `calendar_cache_ttl_seconds` Variable) run only there.

## Test cases

There are 24 cases in six groups: **A** cache is used, **B** cache expires, **C** cache is shared, **D** failures, **E** bad cache data, **F** calendar changes. Nine are already done.

| ID | Test | Setup | Expected | Where | Status |
| --- | --- | --- | --- | --- | --- |
| A1 | No cache: first call goes to the DB | Clear RAM, skip the Variable read for one call | “Invoking GET\_RUN\_DATES”; Variable created or refreshed | `calendar_cache_test` | Done |
| A2 | Variable used when RAM is empty | Clear RAM only | “Cache refreshed from variable”; no DB call | `calendar_cache_test` | Done |
| A3 | RAM used on a repeat call | Call again, change nothing | No plugin log lines; fastest time | `calendar_cache_test` | Done |
| A4 | Run-only and run + exclude cached separately | Use both for one run calendar | Two keys in Admin → Variables | calendar\_cache\_inspect | Done |
| B1 | RAM expired, Variable fresh | Set the RAM expiry in the past | Variable read; no DB call | `calendar_ram_backoff_test` S2 | Done |
| B2 | Variable expired | `cache_ttl_seconds=1`, wait 2 s | Variable read, then DB; new `fetched_at` saved | `calendar_ram_backoff_test` S3 | Done |
| B3 | Real 24 h expiry | Note `cached_at` in the log, check again after 24 h | First call after 24 h goes to the DB | calendar\_cache\_inspect, run again after 24 h | To do |
| B4 | TTL from `calendar_cache_ttl_seconds` | Set it to 300 (test environment only) | Cache refreshes every 5 min | calendar\_cache\_inspect (test environment) | To do |
| C1 | Many DAGs, one calendar | 1000 DAGs at once | Low fetch times; most from the Variable | `calendar_test_1000` | Done |
| C2 | One DB call when the cache expires under load | 10 callers at the same moment, expired cache | Exactly 1 “Invoking GET\_RUN\_DATES” | `calendar_cache_failure_test` | To do |
| C3 | DB call count | `pg_stat_statements` before and after a test | `calls` up about 1 per calendar combination | calendar\_cache\_inspect, before and after a test | To do |
| D1 | Lock busy, old cache exists | Hold the advisory lock from a 2nd connection | Old dates; “already in progress”; no DB call | `calendar_cache_failure_test` | To do |
| D2 | Lock busy, no cache | Lock held, Variable skipped for the call | No next run | `calendar_cache_failure_test` | To do |
| D3 | DB unreachable, old cache exists | Plugin built with a wrong `postgres_conn_id` | Old dates used, error logged | `calendar_cache_failure_test` | To do |
| D4 | 0 rows while a good cache exists | Dummy calendar with a valid but expired cache | Variable deleted; error raised | `calendar_cache_failure_test` | To do |
| D5 | Back-off after 0 rows | Empty calendar called twice; fresh back-off on a good calendar | 2nd call makes no DB call; no run for 60 min | `calendar_ram_backoff_test` S4, S5 | Done |
| D6 | Back-off ends | Back-off entry 61 min old | Variable read; next run returned | `calendar_ram_backoff_test` S6 | Done |
| E1 | Bad JSON in the Variable | Junk in a dummy key | “Ignoring invalid metadata cache”, then DB | `calendar_cache_failure_test` | To do |
| E2 | Wrong cache version | `version` 1 in a dummy key | Ignored, then DB | `calendar_cache_failure_test` | To do |
| E3 | `fetched_at` in the future | Tomorrow’s timestamp in a dummy key | Ignored, then DB | `calendar_cache_failure_test` | To do |
| E4 | Valid hand-written cache | Correct record with made-up dates in a dummy key | Those dates used; no DB call | `calendar_cache_failure_test` | To do |
| E5 | Cache-key collision | Cache for run `a_b` read by run `a` + exclude `b` | Same key, so the other calendar’s dates | `calendar_cache_failure_test` | To do |
| F1 | Calendar change before TTL ends | Add or remove a date in the calendar table | Next run unchanged until the TTL ends | calendar\_cache\_inspect + manual step | To do |
| F2 | Calendar change after cache delete | Delete that `cached_dates_for_...` Variable | Change seen on the next call | calendar\_cache\_inspect + manual step | To do |

## Test DAGs and how to run them

Five DAG files cover the automated cases; each runs once after deploy and again on **Trigger**, and needs only calendar names filled in at the top.

| DAG | File | Fill in | Cases | Results |
| --- | --- | --- | --- | --- |
| `calendar_cache_test` | `calendar_cache_test.py` | `CALENDARS` | A1, A2, A3 | Task `cache_test` → Logs |
| `calendar_ram_backoff_test` | `calendar_ram_backoff_test.py` | `GOOD_RUN_CALENDAR`, `GOOD_EXCLUDE_CALENDAR`, `EMPTY_CALENDAR` | B1, B2, D5, D6 | Task `ram_backoff_test` → Logs |
| `calendar_cache_failure_test` | `calendar_cache_failure_test.py` | `GOOD_RUN_CALENDAR`, `GOOD_EXCLUDE_CALENDAR`, `BAD_CONN_ID`, `DUMMY_PREFIX` | C2, D1–D4, E1–E5 | Task `cache_failure_test` → Logs |
| `calendar_cache_inspect` | `calendar_cache_inspect.py` | `CALENDARS` | A4, B3, B4, C3, F1, F2 (with the manual step) | Task `inspect_cache` → Logs |
| `calendar_test_launch` + `calendar_test_summary` | `calendar_test_1000.py` | `CALENDARS`, `NUM_DAGS` | C1 | `calendar_test_summary` → `summary` → Logs |

**Hands-on testing with `calendar_cache_check`** (`calendar_cache_check.py`, fill in `CALENDARS`): change the cache or the calendar data yourself, then trigger it. It calls the plugin exactly as the scheduler does, with no credentials and nothing forced, and logs the cache before, the path taken, the cache after and OK or CHECK. Edit the Variable in Admin → Variables; its value is `{"version": 2, "fetched_at": <epoch seconds>, "dates": [...]}`, and each run’s log prints ready-to-paste `fetched_at` values.

| Change before the run | Cases | Expected path | Expected after |
| --- | --- | --- | --- |
| Nothing (cache fresh) | A2 | VARIABLE | Cached at unchanged |
| `fetched_at` set to 25 hours ago | B2, B3 | VARIABLE → DB | Cached at = now |
| Variable deleted | A1, F2 | DB | Variable created again |
| A date changed in the calendar table, cache fresh | F1 | VARIABLE | Next run unchanged; DB NOW = STALE |
| `dates` set to a made-up date, `fetched_at` = now | E4 | VARIABLE | Next run = the made-up date |
| `fetched_at` set to tomorrow | E3 | INVALID → DB | Cached at = now |
| `version` set to 1 | E2 | INVALID → DB | Cached at = now |
| Value set to text that is not JSON | E1 | INVALID → DB | Cached at = now |

For A4, B3, B4, C3, F1 and F2, calendar\_cache\_inspect shows the cache age, TTL in effect, cache-vs-DB difference and DB call count; run it before and after the action in the Setup column. The same data can be checked by hand:

```sql
-- cache entries for one run calendar (Airflow metadata DB)
SELECT key FROM variable WHERE key LIKE 'cached_dates_for_prf_nyse_business_next_day%';

-- dates the plugin will get (calendar DB)
SELECT * FROM CALENDAR.GET_RUN_DATES('prf_nyse_business_next_day', 'nyse_holidays');

-- DB calls made (calendar DB, needs pg_stat_statements)
SELECT calls, mean_exec_time FROM pg_stat_statements WHERE query ILIKE '%get_run_dates%';
```

The `val` column of `variable` is Fernet-encrypted (starts `gAAAAA`); read the dates and `fetched_at` in Admin → Variables instead.

## Pass criteria and evidence

A case passes only when the path, the outcome and the side effect all match what is expected; record all three.

- **Path:** the plugin log lines for that call show the expected source (DB, Variable, RAM, back-off or lock busy) and no other.
- **Outcome:** the next run equals the first `GET_RUN_DATES` date after now at the configured run time. Every path in one test returns the same next run.
- **Side effect:** the Variable is created, refreshed, left alone or deleted exactly as expected; for C2 and C3, the number of DB calls is as expected.
- **Timing (recorded, not pass/fail):** RAM and Variable reads should be far faster than a DB fetch. Record the DB, Variable and RAM times for each calendar combination as the baseline.
- **Evidence to keep:** the summary table from each test DAG’s log, the batch ID or run ID, the date, and the calendar names used.

For D2, D4 and E5 the Expected column describes risky behaviour the code is predicted to have. calendar\_cache\_failure\_test reports them as RISK CONFIRMED or RISK NOT SEEN instead of PASS or FAIL; log a confirmed one under Known risks, not as a test error.

## Known risks to confirm

Reading the code shows five cache behaviours that can leave a DAG with no run or the wrong dates; the tests confirm whether each happens in your environment.

| Risk | Case | What happens | Impact |
| --- | --- | --- | --- |
| Temporary problem returns no run | D2 | Lock busy or DB error with no cached dates returns `None` | Scheduler sees no next run for that DAG until it asks again |
| A temporary 0-row result wipes good data | D4 | 0 rows deletes the Variable and starts a 60 min back-off | Every DAG on that calendar gets no run for up to 60 min |
| Back-off ignores a good cache | D5 | Back-off check runs before the Variable is read | No run for 60 min even though cached dates exist |
| Cache-key collision | E5 | Names are joined with `_`, so run `a_b` and run `a` + exclude `b` share a key | One combination can get another’s dates |
| Slow pickup of calendar changes | F1 | Cache stays fresh for the full TTL | A date added or removed can take up to 24 h to take effect |

Two more need only a quick check: a bad `calendar_cache_ttl_seconds` value raises an error for every calendar DAG, and a key longer than 250 characters fails `Variable.set`.

D3 needs checking on the real plugin: on the test setup, a missing connection ID raised an error instead of falling back to the cached dates, because the plugin catches only psycopg2, SQLAlchemy, `ValueError` and `OSError` errors. Set `BAD_CONN_ID` to a real connection with a wrong host to test a network failure as well.

## Execution order

Run the cheapest, safest checks first and finish with load and shared-setting tests, so a failure early on is found before it is hidden by a big run.

1. **Baseline (A1–A3):** `calendar_cache_test` with 2–3 known-good combinations, run-only and run + exclude. Record DB, Variable and RAM times.
2. **Expiry and back-off (B1, B2, D5, D6):** `calendar_ram_backoff_test` with one good and one empty calendar.
3. **Failures and bad data (C2, D1–D4, E1–E5):** `calendar_cache_failure_test`.
4. **Load (C1, C3):** `calendar_test_1000` at 10 DAGs, then 1000, with `calendar_cache_inspect run before and after for the DB call count`.
5. **Manual checks (A4, B3, F1, F2):** calendar\_cache\_inspect before and after each action: a look at the cache keys, a date change in the calendar table, a 24 h wait.
6. **Shared setting (B4):** test environment only; set `calendar_cache_ttl_seconds` to 300, observe, then delete it.

After each step, set the Status of its cases in the Test cases table and keep the summary table from the log.
