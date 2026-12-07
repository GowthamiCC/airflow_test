"""
Shared logic for the calendar load-test scenarios (Airflow 3.0).

Not a DAG file by itself. The three scenario files
  calendar_test_run_only.py, calendar_test_exclude_only.py, calendar_test_run_and_exclude.py
import build_scenario() from here. Keep this file in the same dags/ folder.

Each scenario creates:
  * N test DAGs  (one calendar combination each)  ->  cal_<scenario>_<test_id>_001 ... _N
  * 1 summary DAG                                  ->  cal_<scenario>_<test_id>_summary
All of them run ONCE, right after deploy (schedule="@once", unpaused at creation).
Change TEST_ID in the scenario file to run that scenario again.
"""
from datetime import datetime, timedelta, timezone
import logging
import socket
import time

from airflow.sdk import DAG, Param
from airflow.providers.standard.operators.python import PythonOperator

log = logging.getLogger("airflow.task")

START_DATE = datetime(2026, 12, 6, tzinfo=timezone.utc)
RUN_ID = f"scheduled__{START_DATE.isoformat()}"   # run_id of every @once test run
BAR = "█" * 90


# --------------------------------------------------------------------------- helpers
def make_combos(num_dags=None, run_calendars=None, exclude_calendars=None, all_combinations=False):
    """Build one (run_calendar, exclude_calendar) pair per DAG.

    num_dags=None (default): one DAG per calendar in the longer list.
    num_dags=N: exactly N DAGs; shorter lists repeat from the start.
    all_combinations=True: every run calendar x every exclude calendar
        (e.g. 10 x 20 = 200 DAGs); num_dags is then ignored.
    None / empty list means 'not used' for that side.
    """
    runs = [c.strip() for c in (run_calendars or []) if c and c.strip()]
    excls = [c.strip() for c in (exclude_calendars or []) if c and c.strip()]
    if not runs and not excls:
        raise ValueError("No calendar names given - fill RUN_CALENDARS and/or EXCLUDE_CALENDARS")

    if all_combinations and runs and excls:
        return [(r, e) for r in runs for e in excls]

    if num_dags is None:
        num_dags = max(len(runs), len(excls))

    def pick(values, i):
        return values[i % len(values)] if values else None

    return [(pick(runs, i), pick(excls, i)) for i in range(num_dags)]


def _make_timetable(run_cal, excl_cal):
    from custom_calendar_timetable import CustomCalendarTimetables

    kwargs = {}
    if run_cal is not None:
        kwargs["run_calendar"] = run_cal
    if excl_cal is not None:
        kwargs["exclude_calendar"] = excl_cal
    return CustomCalendarTimetables(**kwargs)


def _time_calendar_fetch(run_cal, excl_cal):
    """Time building the timetable + next_dagrun_info() (where the calendar DB read happens)."""
    from airflow.timetables.base import TimeRestriction

    t0 = time.perf_counter()
    tt = _make_timetable(run_cal, excl_cal)
    t1 = time.perf_counter()
    info = tt.next_dagrun_info(
        last_automated_data_interval=None,
        restriction=TimeRestriction(earliest=datetime.now(timezone.utc), latest=None, catchup=False),
    )
    t2 = time.perf_counter()
    return {
        "init_sec": round(t1 - t0, 3),
        "next_sec": round(t2 - t1, 3),
        "total_fetch_sec": round(t2 - t0, 3),
        "next_run_after": str(info.run_after) if info else None,
    }


def _ms(v):
    return "n/a" if v is None else f"{round(v * 1000)} ms"


def _pct(values, p):
    if not values:
        return None
    s = sorted(values)
    k = max(0, min(len(s) - 1, round(p / 100 * (len(s) - 1))))
    return s[k]


# --------------------------------------------------------------------------- test task
def _probe(scenario, dag_index, run_cal, excl_cal, hold_seconds, **context):
    started = datetime.now(timezone.utc)

    # ---- DB FETCH: load the calendar exactly like the scheduler does ----
    try:
        fetch = _time_calendar_fetch(run_cal, excl_cal)
        fetch["error"] = None
    except Exception as exc:
        fetch = {"init_sec": None, "next_sec": None, "total_fetch_sec": None,
                 "next_run_after": None, "error": repr(exc)}

    log.warning(BAR)
    if fetch["error"]:
        log.error(f"██  DB FETCH FAILED   {scenario} #{dag_index:03d}   run={run_cal}  exclude={excl_cal}")
        log.error(f"██  {fetch['error']}")
    else:
        log.warning(f"██  DB FETCH TIME   {scenario} #{dag_index:03d}:   "
                    f"{_ms(fetch['total_fetch_sec'])}   ({fetch['total_fetch_sec']} s)")
        log.warning(f"██  run_calendar={run_cal}   exclude_calendar={excl_cal}   "
                    f"next_run_after={fetch['next_run_after']}")
    log.warning(BAR)

    dag_run = context.get("dag_run")
    run_start = getattr(dag_run, "queued_at", None) or getattr(dag_run, "start_date", None)
    lag = (started - run_start).total_seconds() if run_start else None

    time.sleep(hold_seconds)   # keeps the DAGs running at the same time

    finished = datetime.now(timezone.utc)
    run_s = round((finished - started).total_seconds(), 2)
    log.info(f"[CAL-TEST] {scenario} #{dag_index:03d} host={socket.gethostname()} "
             f"started={started.isoformat(timespec='milliseconds')} lag_s={lag} run_s={run_s}")
    return {
        "dag": dag_index,
        "run_calendar": run_cal,
        "exclude_calendar": excl_cal,
        "started_utc": started.isoformat(timespec="milliseconds"),
        "finished_utc": finished.isoformat(timespec="milliseconds"),
        "start_lag_sec": None if lag is None else round(lag, 2),
        "calendar_fetch_total_sec": fetch["total_fetch_sec"],
        "calendar_init_sec": fetch["init_sec"],
        "calendar_next_sec": fetch["next_sec"],
        "next_run_after": fetch["next_run_after"],
        "calendar_error": fetch["error"],
        "hold_sec": hold_seconds,
        "duration_sec": run_s,
        "total_sec": None if lag is None else round(lag + run_s, 2),
    }


# --------------------------------------------------------------------------- summary task
def _summarize(scenario, dag_ids, poll_seconds, **context):
    params = context["params"]
    max_wait = int(params.get("max_wait_seconds", 1800))
    fresh = int(params.get("fresh_window_seconds", 900))
    run_id = params.get("target_run_id") or RUN_ID
    ti = context["ti"]
    t_start = datetime.now(timezone.utc)
    not_before = (datetime.min.replace(tzinfo=timezone.utc) if fresh <= 0
                  else t_start - timedelta(seconds=fresh))

    found = {}
    while True:
        for dag_id in dag_ids:
            if dag_id in found:
                continue
            try:
                res = ti.xcom_pull(dag_id=dag_id, task_ids="probe", key="return_value", run_id=run_id)
            except Exception:
                res = None
            if res and res.get("started_utc") and datetime.fromisoformat(res["started_utc"]) >= not_before:
                found[dag_id] = res
        waited = int((datetime.now(timezone.utc) - t_start).total_seconds())
        log.info(f"[CAL-SUMMARY] {len(found)}/{len(dag_ids)} DAGs finished (waited {waited}s)")
        if len(found) == len(dag_ids) or waited >= max_wait:
            break
        time.sleep(poll_seconds)

    rows = [(d, found[d]) for d in dag_ids if d in found]
    missing = [d for d in dag_ids if d not in found]
    ok = [r for _, r in rows if not r.get("calendar_error")]
    fetch = [r["calendar_fetch_total_sec"] for r in ok if r.get("calendar_fetch_total_sec") is not None]
    totals = [r["total_sec"] for _, r in rows if r.get("total_sec") is not None]
    lags = [r["start_lag_sec"] for _, r in rows if r.get("start_lag_sec") is not None]
    errors = [(d, r) for d, r in rows if r.get("calendar_error")]

    # peak number of DAGs running at the same moment
    events = []
    for _, r in rows:
        events.append((datetime.fromisoformat(r["started_utc"]), 1))
        events.append((datetime.fromisoformat(r["finished_utc"]), -1))
    peak = cur = 0
    for _, delta in sorted(events, key=lambda e: (e[0], e[1])):
        cur += delta
        peak = max(peak, cur)

    starts = [datetime.fromisoformat(r["started_utc"]) for _, r in rows]
    spread = round((max(starts) - min(starts)).total_seconds(), 2) if starts else None

    # ==== 1) DB FETCH - highlighted first ====
    log.warning(BAR)
    log.warning(f"██  >>> DB FETCH TIME <<<   scenario: {scenario.upper()}   "
                f"({len(rows)}/{len(dag_ids)} DAGs reported, {len(errors)} fetch errors)")
    log.warning(BAR)
    log.warning(f"██  MIN {_ms(min(fetch) if fetch else None)}   "
                f"AVG {_ms(sum(fetch) / len(fetch) if fetch else None)}   "
                f"P95 {_ms(_pct(fetch, 95))}   MAX {_ms(max(fetch) if fetch else None)}")
    log.warning(f"██  peak DAGs running together: {peak}   start spread: {spread} s")
    log.warning(BAR)
    for d, r in rows:
        line = (f"██  DB FETCH  {d:<36} {('FAILED' if r.get('calendar_error') else _ms(r.get('calendar_fetch_total_sec'))):>8}"
                f"   run={r.get('run_calendar')}  exclude={r.get('exclude_calendar')}")
        (log.error if r.get("calendar_error") else log.warning)(line)
    for d in missing:
        log.error(f"██  DB FETCH  {d:<36} {'no result':>8}")
    log.warning(BAR)

    # ==== 2) details table ====
    legend = [
        "LEGEND: DB_FETCH = calendar load from DB + next-date calc | HOLD_s = deliberate sleep",
        "        run_s = DB_FETCH + HOLD_s + overhead | lag_s = DAG run start -> task start (pod startup)",
        "        total_s = lag_s + run_s (TOTAL DAG run time)",
        "",
    ]
    hdr = (f"{'dag_id':<36} {'DB_FETCH':>9} {'HOLD_s':>7} {'run_s':>7} {'lag_s':>7} {'total_s':>8} | "
           f"{'run_calendar':<30} {'exclude_calendar':<30} next_run_after")
    lines = legend + [hdr, "-" * len(hdr)]
    for d, r in rows:
        fcell = "FAILED" if r.get("calendar_error") else _ms(r.get("calendar_fetch_total_sec"))
        lines.append(
            f"{d:<36} {fcell:>9} {str(r.get('hold_sec')):>7} {str(r.get('duration_sec')):>7} "
            f"{str(r.get('start_lag_sec')):>7} {str(r.get('total_sec')):>8} | "
            f"{str(r.get('run_calendar')):<30} {str(r.get('exclude_calendar')):<30} {r.get('next_run_after')}"
        )
    for d in missing:
        lines.append(f"{d:<36} {'-':>9}  NOT FINISHED / NO RESULT")
    lines += [
        "",
        f"DB_FETCH  min/avg/p95/max : {_ms(min(fetch) if fetch else None)} / "
        f"{_ms(sum(fetch) / len(fetch) if fetch else None)} / {_ms(_pct(fetch, 95))} / {_ms(max(fetch) if fetch else None)}",
        f"total_s   min/avg/max     : {min(totals) if totals else None} / "
        f"{round(sum(totals) / len(totals), 2) if totals else None} / {max(totals) if totals else None}",
        f"lag_s     avg/max         : {round(sum(lags) / len(lags), 2) if lags else None} / {max(lags) if lags else None}",
        f"peak running together     : {peak} of {len(dag_ids)}",
        f"start spread              : {spread} s",
        f"missing                   : {missing or 'none'}",
    ]
    if errors:
        lines.append("")
        lines.append("FETCH ERRORS:")
        for d, r in errors:
            lines.append(f"  {d}: run={r.get('run_calendar')} exclude={r.get('exclude_calendar')} -> {r['calendar_error']}")
    log.info(f"[CAL-SUMMARY] {scenario} details\n" + "\n".join(lines))

    # ==== 3) one-line result at the end ====
    log.warning(f"██  RESULT {scenario.upper()}:  DB FETCH  MIN {_ms(min(fetch) if fetch else None)} | "
                f"AVG {_ms(sum(fetch) / len(fetch) if fetch else None)} | "
                f"MAX {_ms(max(fetch) if fetch else None)}   "
                f"{len(rows)}/{len(dag_ids)} DAGs, {len(errors)} errors, peak together {peak}")

    return {
        "scenario": scenario, "dags_reported": len(rows), "dags_missing": missing,
        "fetch_errors": len(errors), "peak_running_together": peak, "start_spread_sec": spread,
        "db_fetch_min_sec": min(fetch) if fetch else None,
        "db_fetch_avg_sec": round(sum(fetch) / len(fetch), 3) if fetch else None,
        "db_fetch_p95_sec": _pct(fetch, 95),
        "db_fetch_max_sec": max(fetch) if fetch else None,
        "total_avg_sec": round(sum(totals) / len(totals), 2) if totals else None,
    }


# --------------------------------------------------------------------------- builder
def build_scenario(scenario, test_id, combos, hold_seconds, target_globals):
    """Create the test DAGs + summary DAG for one scenario and register them."""
    prefix = f"cal_{scenario}_{test_id}"
    tags_base = ["calendar-test", f"scenario:{scenario}", f"test:{test_id}"]
    dag_ids = []
    width = max(3, len(str(len(combos))))   # 001..100, or 0001..1000 for bigger tests

    for i, (run_cal, excl_cal) in enumerate(combos, start=1):
        dag_id = f"{prefix}_{i:0{width}d}"
        dag_ids.append(dag_id)
        with DAG(
            dag_id=dag_id,
            schedule="@once",
            start_date=START_DATE,
            catchup=False,
            is_paused_upon_creation=False,
            max_active_runs=1,
            tags=tags_base,
            default_args={"retries": 0, "execution_timeout": timedelta(minutes=30)},
        ) as dag:
            PythonOperator(
                task_id="probe",
                python_callable=_probe,
                op_kwargs={"scenario": scenario, "dag_index": i, "run_cal": run_cal,
                           "excl_cal": excl_cal, "hold_seconds": hold_seconds},
            )
        target_globals[dag_id] = dag

    summary_id = f"{prefix}_summary"
    with DAG(
        dag_id=summary_id,
        schedule="@once",
        start_date=START_DATE,
        catchup=False,
        is_paused_upon_creation=False,
        max_active_runs=1,
        tags=tags_base + ["summary"],
        params={
            "max_wait_seconds": Param(1800, type="integer", minimum=0),
            # set to 0 when re-running ONLY the summary on results that already exist
            "fresh_window_seconds": Param(900, type="integer", minimum=0),
            "target_run_id": Param(RUN_ID, type="string"),
        },
        default_args={"retries": 0, "execution_timeout": timedelta(minutes=40)},
    ) as sdag:
        PythonOperator(
            task_id="summary",
            python_callable=_summarize,
            op_kwargs={"scenario": scenario, "dag_ids": dag_ids, "poll_seconds": 15},
        )
    target_globals[summary_id] = sdag
