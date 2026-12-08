"""
Shared logic for the calendar load-test scenarios (Airflow 3.0).

Not a DAG file by itself. The scenario files
  calendar_test_run_only.py, calendar_test_exclude_only.py,
  calendar_test_run_and_exclude.py, calendar_test_cron_only.py
import from here. Keep this file in the same dags/ folder.

Each scenario creates:
  * one test DAG per timetable setting  ->  cal_<scenario>_<test_id>_001 ... _N
  * one summary DAG                     ->  cal_<scenario>_<test_id>_summary
All of them run ONCE, right after deploy (schedule="@once", unpaused at creation).
Change TEST_ID in the scenario file to run that scenario again.

Every test DAG builds CustomCalendarTimetables(**settings) - e.g.
  {"run_calendar": "x", "exclude_calendar": "y"}  or  {"cron": "0 17 * * 3"}
- and times how long it takes to produce the next run date.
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


# --------------------------------------------------------------------------- building settings
def _clean(values):
    return [v.strip() for v in (values or []) if v and str(v).strip()]


def make_combos(num_dags=None, run_calendars=None, exclude_calendars=None, all_combinations=False):
    """One {"run_calendar", "exclude_calendar"} dict per DAG.

    num_dags=None (default): one DAG per calendar in the longer list.
    num_dags=N: exactly N DAGs; shorter lists repeat from the start.
    all_combinations=True: every run calendar x every exclude calendar.
    """
    runs, excls = _clean(run_calendars), _clean(exclude_calendars)
    if not runs and not excls:
        raise ValueError("No calendar names given - fill RUN_CALENDARS and/or EXCLUDE_CALENDARS")

    if all_combinations and runs and excls:
        pairs = [(r, e) for r in runs for e in excls]
    else:
        n = num_dags if num_dags is not None else max(len(runs), len(excls))
        pick = lambda vals, i: vals[i % len(vals)] if vals else None  # noqa: E731
        pairs = [(pick(runs, i), pick(excls, i)) for i in range(n)]

    return [{"run_calendar": r, "exclude_calendar": e} for r, e in pairs]


def make_cron_combos(crons, num_dags=None, extra_kwargs=None, cron_kwarg="cron"):
    """One {cron_kwarg: expression, **extra_kwargs} dict per DAG.

    num_dags=None: one DAG per cron expression; num_dags=N repeats the list.
    extra_kwargs: anything else your timetable needs for every DAG (e.g. timezone).
    """
    exprs = _clean(crons)
    if not exprs:
        raise ValueError("No cron expressions given - fill CRONS")
    n = num_dags if num_dags is not None else len(exprs)
    return [{cron_kwarg: exprs[i % len(exprs)], **(extra_kwargs or {})} for i in range(n)]


def make_calendar_cron_combos(run_calendars, crons, exclude_calendars=None, num_dags=None,
                              all_combinations=True, extra_kwargs=None, cron_kwarg="cron"):
    """One {"run_calendar", ["exclude_calendar"], cron_kwarg, **extra} dict per DAG.

    all_combinations=True (default): every run calendar x every cron
        (5 calendars x 10 crons = 50 DAGs). num_dags, if set, cuts or repeats that list.
    all_combinations=False: paired by position; the longer list sets the count.
    exclude_calendars: optional; paired with the run calendar by position.
    """
    runs, exprs, excls = _clean(run_calendars), _clean(crons), _clean(exclude_calendars)
    if not runs or not exprs:
        raise ValueError("Fill both RUN_CALENDARS and CRONS")
    excl_for = {r: (excls[i % len(excls)] if excls else None) for i, r in enumerate(runs)}

    if all_combinations:
        base = [(r, c) for r in runs for c in exprs]
    else:
        n = max(len(runs), len(exprs))
        base = [(runs[i % len(runs)], exprs[i % len(exprs)]) for i in range(n)]
    if num_dags is not None:
        base = [base[i % len(base)] for i in range(num_dags)]

    out = []
    for r, c in base:
        d = {"run_calendar": r}
        if excl_for[r] is not None:
            d["exclude_calendar"] = excl_for[r]
        d[cron_kwarg] = c
        d.update(extra_kwargs or {})
        out.append(d)
    return out


def describe(settings):
    """Short text for logs: run=.. exclude=.. cron=.."""
    parts = []
    for k, v in settings.items():
        if v is None:
            continue
        short = {"run_calendar": "run", "exclude_calendar": "exclude"}.get(k, k)
        parts.append(f"{short}='{v}'" if k == "cron" else f"{short}={v}")
    return "  ".join(parts) or "(none)"


# --------------------------------------------------------------------------- timing
def _make_timetable(settings):
    from custom_calendar_timetable import CustomCalendarTimetables

    return CustomCalendarTimetables(**{k: v for k, v in settings.items() if v is not None})


def _time_timetable(settings):
    """Time building the timetable + next_dagrun_info() (calendar DB read happens in here)."""
    from airflow.timetables.base import TimeRestriction

    t0 = time.perf_counter()
    tt = _make_timetable(settings)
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
        "run_after": info.run_after if info else None,
    }


def _cron_expected(expr, after):
    """Next time the cron expression fires after `after` (UTC), using croniter (an Airflow dependency)."""
    try:
        from croniter import croniter

        return croniter(expr, after).get_next(datetime)
    except Exception:
        return None


def _ms(v):
    return "n/a" if v is None else f"{round(v * 1000)} ms"


def _pct(values, p):
    if not values:
        return None
    s = sorted(values)
    return s[max(0, min(len(s) - 1, round(p / 100 * (len(s) - 1))))]


# --------------------------------------------------------------------------- test task
def _probe(scenario, dag_index, settings, hold_seconds, label, **context):
    started = datetime.now(timezone.utc)
    desc = describe(settings)

    try:
        fetch = _time_timetable(settings)
        fetch["error"] = None
    except Exception as exc:
        fetch = {"init_sec": None, "next_sec": None, "total_fetch_sec": None,
                 "run_after": None, "error": repr(exc)}

    # cron check
    #   cron only          -> next run must be EXACTLY the cron's next time
    #   cron + calendar(s) -> next run must fall ON a cron time; the calendar may push it
    #                         to a later day ("calendar moved")
    cron_expected, cron_match, cron_moved = None, None, None
    has_calendar = bool(settings.get("run_calendar") or settings.get("exclude_calendar"))
    if settings.get("cron") and fetch["run_after"] is not None:
        exp = _cron_expected(settings["cron"], started)
        if exp is not None:
            cron_expected = exp.isoformat()
            if has_calendar:
                try:
                    from croniter import croniter

                    cron_match = bool(croniter.match(settings["cron"], fetch["run_after"]))
                except Exception:
                    cron_match = None
                cron_moved = (fetch["run_after"] - exp).total_seconds() >= 1
            else:
                cron_match = abs((fetch["run_after"] - exp).total_seconds()) < 1

    next_run = str(fetch["run_after"]) if fetch["run_after"] is not None else None

    log.warning(BAR)
    if fetch["error"]:
        log.error(f"██  {label} FAILED   {scenario} #{dag_index:03d}   {desc}")
        log.error(f"██  {fetch['error']}")
    else:
        log.warning(f"██  {label}   {scenario} #{dag_index:03d}:   "
                    f"{_ms(fetch['total_fetch_sec'])}   ({fetch['total_fetch_sec']} s)")
        log.warning(f"██  {desc}   next_run_after={next_run}")
        if next_run is None:
            log.error("██  NO NEXT RUN - no error was raised; the calendar may not exist / has no dates")
        if cron_match is False:
            if has_calendar:
                log.error(f"██  CRON CHECK: next run {next_run} is NOT a time the cron allows")
            else:
                log.error(f"██  CRON CHECK: timetable says {next_run} but cron gives {cron_expected}")
        elif cron_match is True:
            if has_calendar and cron_moved:
                log.warning(f"██  CRON CHECK: on a cron time; calendar moved it from {cron_expected}")
            else:
                log.warning("██  CRON CHECK: next run matches the cron expression")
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
        "settings": settings,
        "schedule": desc,
        "started_utc": started.isoformat(timespec="milliseconds"),
        "finished_utc": finished.isoformat(timespec="milliseconds"),
        "start_lag_sec": None if lag is None else round(lag, 2),
        "calendar_fetch_total_sec": fetch["total_fetch_sec"],
        "calendar_init_sec": fetch["init_sec"],
        "calendar_next_sec": fetch["next_sec"],
        "next_run_after": next_run,
        "cron_expected": cron_expected,
        "cron_match": cron_match,
        "cron_moved_by_calendar": cron_moved,
        "calendar_error": fetch["error"],
        "hold_sec": hold_seconds,
        "duration_sec": run_s,
        "total_sec": None if lag is None else round(lag + run_s, 2),
    }


# --------------------------------------------------------------------------- summary task
def _summarize(scenario, dag_ids, poll_seconds, label, **context):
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
    cron_checked = [(d, r) for d, r in rows if r.get("cron_match") is not None]
    cron_bad = [(d, r) for d, r in cron_checked if r.get("cron_match") is False]
    no_next = [(d, r) for d, r in rows if not r.get("calendar_error") and not r.get("next_run_after")]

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

    f_min = min(fetch) if fetch else None
    f_avg = sum(fetch) / len(fetch) if fetch else None
    f_p95 = _pct(fetch, 95)
    f_max = max(fetch) if fetch else None

    # ==== 1) timing - highlighted first ====
    log.warning(BAR)
    log.warning(f"██  >>> {label} <<<   scenario: {scenario.upper()}   "
                f"({len(rows)}/{len(dag_ids)} DAGs reported, {len(errors)} errors)")
    log.warning(BAR)
    log.warning(f"██  MIN {_ms(f_min)}   AVG {_ms(f_avg)}   P95 {_ms(f_p95)}   MAX {_ms(f_max)}")
    log.warning(f"██  peak DAGs running together: {peak}   start spread: {spread} s")
    distinct_next = sorted({str(r.get("next_run_after")) for r in ok if r.get("next_run_after")})
    log.warning(f"██  distinct next runs: {len(distinct_next)}"
                + (f"   (all DAGs agree: {distinct_next[0]})" if len(distinct_next) == 1 else ""))
    if no_next:
        log.error(f"██  NO NEXT RUN: {len(no_next)} DAG(s) got no next run and no error "
                  f"(calendar name missing in DB / no dates?) - listed below")
    if cron_checked:
        (log.error if cron_bad else log.warning)(
            f"██  CRON CHECK: {len(cron_checked) - len(cron_bad)}/{len(cron_checked)} next runs OK "
            f"({sum(1 for _, r in cron_checked if r.get('cron_match') and r.get('cron_moved_by_calendar'))} "
            f"moved to a later day by the calendar)")
    log.warning(BAR)
    for d, r in rows:
        cell = "FAILED" if r.get("calendar_error") else _ms(r.get("calendar_fetch_total_sec"))
        mark = "" if r.get("cron_match") is None else (
            ("  cron OK (calendar moved)" if r.get("cron_moved_by_calendar") else "  cron OK")
            if r["cron_match"] else "  CRON MISMATCH")
        nn = (not r.get("calendar_error")) and not r.get("next_run_after")
        line = f"██  {label:<14} {d:<36} {cell:>8}   {r.get('schedule')}{mark}" + ("   NO NEXT RUN" if nn else "")
        (log.error if (r.get("calendar_error") or r.get("cron_match") is False or nn) else log.warning)(line)
    for d in missing:
        log.error(f"██  {label:<14} {d:<36} {'no result':>8}")
    log.warning(BAR)

    # ==== 2) details table ====
    legend = [
        f"LEGEND: {label} = build timetable + calculate next run (includes calendar DB read when calendars are used)",
        "        HOLD_s = deliberate sleep | run_s = timing + HOLD_s + overhead",
        "        lag_s = DAG run start -> task start (pod startup) | total_s = lag_s + run_s (TOTAL DAG run time)",
        "",
    ]
    show_cron = bool(cron_checked)
    hdr = (f"{'dag_id':<36} {'TIME':>9} {'HOLD_s':>7} {'run_s':>7} {'lag_s':>7} {'total_s':>8} | "
           f"{'schedule':<62} {'next_run_after':<27}" + (f" {'cron_only_next':<27} check" if show_cron else ""))
    lines = legend + [hdr, "-" * len(hdr)]
    for d, r in rows:
        cell = "FAILED" if r.get("calendar_error") else _ms(r.get("calendar_fetch_total_sec"))
        line = (f"{d:<36} {cell:>9} {str(r.get('hold_sec')):>7} {str(r.get('duration_sec')):>7} "
                f"{str(r.get('start_lag_sec')):>7} {str(r.get('total_sec')):>8} | "
                f"{str(r.get('schedule'))[:62]:<62} {str(r.get('next_run_after'))[:27]:<27}")
        if show_cron:
            chk = "-" if r.get("cron_match") is None else (
                ("OK, calendar moved" if r.get("cron_moved_by_calendar") else "OK")
                if r["cron_match"] else "MISMATCH")
            line += f" {str(r.get('cron_expected'))[:27]:<27} {chk}"
        lines.append(line)
    for d in missing:
        lines.append(f"{d:<36} {'-':>9}  NOT FINISHED / NO RESULT")
    lines += [
        "",
        f"{label:<14} min/avg/p95/max : {_ms(f_min)} / {_ms(f_avg)} / {_ms(f_p95)} / {_ms(f_max)}",
        f"total_s        min/avg/max     : {min(totals) if totals else None} / "
        f"{round(sum(totals) / len(totals), 2) if totals else None} / {max(totals) if totals else None}",
        f"lag_s          avg/max         : {round(sum(lags) / len(lags), 2) if lags else None} / {max(lags) if lags else None}",
        f"peak running together          : {peak} of {len(dag_ids)}",
        f"start spread                   : {spread} s",
        f"missing                        : {missing or 'none'}",
        f"distinct next runs             : {len(distinct_next)}  {distinct_next[:5]}"
        + (" ..." if len(distinct_next) > 5 else ""),
    ]
    if errors:
        lines += ["", "ERRORS:"] + [f"  {d}: {r.get('schedule')} -> {r['calendar_error']}" for d, r in errors]
    if no_next:
        lines += ["", "NO NEXT RUN (no error raised - check these calendar names exist in the DB):"] + [
            f"  {d}: {r.get('schedule')}" for d, r in no_next]
    if cron_bad:
        lines += ["", "CRON MISMATCHES (next run is not a time the cron expression allows):"] + [
            f"  {d}: {r.get('schedule')}  timetable={r.get('next_run_after')}  cron={r.get('cron_expected')}"
            for d, r in cron_bad]
    log.info(f"[CAL-SUMMARY] {scenario} details\n" + "\n".join(lines))

    # ==== 3) one-line result at the end ====
    cron_txt = f", cron OK {len(cron_checked) - len(cron_bad)}/{len(cron_checked)}" if cron_checked else ""
    cron_txt += f", NO NEXT RUN {len(no_next)}" if no_next else ""
    log.warning(f"██  RESULT {scenario.upper()}:  {label}  MIN {_ms(f_min)} | AVG {_ms(f_avg)} | "
                f"MAX {_ms(f_max)}   {len(rows)}/{len(dag_ids)} DAGs, {len(errors)} errors{cron_txt}, "
                f"peak together {peak}")

    return {
        "scenario": scenario, "dags_reported": len(rows), "dags_missing": missing,
        "errors": len(errors), "cron_checked": len(cron_checked), "cron_mismatches": len(cron_bad),
        "peak_running_together": peak, "start_spread_sec": spread,
        "distinct_next_runs": len(distinct_next),
        "no_next_run": len(no_next),
        "time_min_sec": f_min, "time_avg_sec": None if f_avg is None else round(f_avg, 3),
        "time_p95_sec": f_p95, "time_max_sec": f_max,
        "total_avg_sec": round(sum(totals) / len(totals), 2) if totals else None,
    }


# --------------------------------------------------------------------------- builder
def build_scenario(scenario, test_id, combos, hold_seconds, target_globals, label="DB FETCH",
                   max_wait_seconds=1800):
    """Create one test DAG per settings dict in `combos` + one summary DAG, and register them."""
    prefix = f"cal_{scenario}_{test_id}"
    tags_base = ["calendar-test", f"scenario:{scenario}", f"test:{test_id}"]
    dag_ids = []
    width = max(3, len(str(len(combos))))   # 001..100, or 0001..1000 for bigger tests

    for i, settings in enumerate(combos, start=1):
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
            doc_md=f"Calendar load test - {scenario}: `{describe(settings)}`",
            default_args={"retries": 0, "execution_timeout": timedelta(minutes=30)},
        ) as dag:
            PythonOperator(
                task_id="probe",
                python_callable=_probe,
                op_kwargs={"scenario": scenario, "dag_index": i, "settings": dict(settings),
                           "hold_seconds": hold_seconds, "label": label},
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
            "max_wait_seconds": Param(max_wait_seconds, type="integer", minimum=0),
            # set to 0 when re-running ONLY the summary on results that already exist
            "fresh_window_seconds": Param(900, type="integer", minimum=0),
            "target_run_id": Param(RUN_ID, type="string"),
        },
        default_args={"retries": 0,
                      "execution_timeout": timedelta(seconds=max_wait_seconds + 600)},
    ) as sdag:
        PythonOperator(
            task_id="summary",
            python_callable=_summarize,
            op_kwargs={"scenario": scenario, "dag_ids": dag_ids, "poll_seconds": 15, "label": label},
        )
    target_globals[summary_id] = sdag
