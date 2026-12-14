"""The agent contract: JSON events, exit codes, never a question without a terminal."""

from __future__ import annotations

import json
import queue

import pytest

from conftest import PLANNER_LOG, RESULT, FakeApi, dry_run_log, events_of, json_line, json_ui, progress_line
from hf_s3ream_cli import IMAGE, hub
from hf_s3ream_cli.events import Exit
from hf_s3ream_cli.flow import Options, Session
from hf_s3ream_cli.main import main


def session(api):
    ui, buf = json_ui()
    cancels = []
    s = Session(api, ui, queue.Queue(), keys=False, spawn_cancel=lambda ns, j: cancels.append(j))
    s.sweep_every_s = 0
    return s, buf, cancels


def copy(api, **kw):
    s, buf, cancels = session(api)
    opts = Options(source="s3://src/prefix/", dest="alice/dst", **kw)
    try:
        code = s.copy(opts)
    except hub.Fail as e:  # main() turns this into an error event
        s.ui.emit(e.event())
        code = int(e.exit_code)
    return code, events_of(buf.getvalue()), cancels


def types(evs):
    return [e["type"] for e in evs]


def test_a_full_copy_reads_as_events():
    api = FakeApi([dry_run_log(), PLANNER_LOG + [RESULT]])
    code, evs, _ = copy(api, yes=True)
    assert code == Exit.OK
    t = types(evs)
    assert t[:5] == ["start", "account", "bucket", "source", "plan"]
    assert "started" in t and t[-1] == "result"
    plan = next(e for e in evs if e["type"] == "plan")
    assert plan["usd"] == 0.0017 and plan["estimated"] is True
    result = evs[-1]
    assert result["state"] == "completed" and result["verified"] is True and result["exit_code"] == 0
    assert result["files"] == 8 and result["bytes"] == 2000
    progress = [e for e in evs if e["type"] == "progress"]
    assert progress[-1]["pct"] == 100.0 and max(e["mibps"] for e in progress) == 120.0
    # The planner runs the plan of the dry-run, with the run label.
    dry, planner = api.jobs
    assert dry["command"] == ["hf-s3ream", "s3://src/prefix/", "alice/dst", "--dry-run", "--dry-run-max-secs", "120"]
    assert dry["timeout"] == 300
    cmd = planner["command"]
    flags = dict(zip(cmd[4::2], cmd[5::2], strict=False))
    assert cmd[3] == "--plan"
    assert flags["--copier-flavor"] == "cpu-upgrade" and flags["--copier-image"] == IMAGE
    assert flags["--run-label"] == planner["labels"]["hf-s3ream-run"] == result["run"]
    assert planner["flavor"] == "cpu-basic" and planner["timeout"] == 7200


def test_a_dry_run_creates_no_bucket():
    """The Job's write check fails on a bucket that does not exist yet:
    expected, not an error."""
    api = FakeApi([dry_run_log(bucket="error")])
    code, evs, _ = copy(api, dry_run=True)
    assert code == Exit.OK and not api.bucket_exists
    bucket = next(e for e in evs if e["type"] == "bucket")
    assert bucket["exists"] is False and bucket["created"] is False and bucket["private"] is True
    assert evs[-1]["type"] == "plan"


def test_a_new_bucket_is_created_after_the_confirmation_before_the_planner():
    api = FakeApi([dry_run_log(bucket="error"), PLANNER_LOG + [RESULT]])
    code, evs, _ = copy(api, yes=True)
    assert code == Exit.OK and api.bucket_created_after_jobs == 1  # the dry-run only
    buckets = [e for e in evs if e["type"] == "bucket"]
    assert [(b["exists"], b["created"]) for b in buckets] == [(False, False), (True, True)]
    t = types(evs)
    assert t.index("plan") < t.index("bucket", t.index("plan")) < t.index("started")


@pytest.mark.parametrize("kw", [{}, {"yes": True, "max_cost": 0.001}])
def test_a_copy_that_does_not_start_leaves_no_bucket(kw):
    api = FakeApi([dry_run_log(bucket="error")])
    code, _, _ = copy(api, **kw)
    assert code == Exit.NOT_STARTED and not api.bucket_exists


def test_an_existing_bucket_is_only_read():
    api = FakeApi([dry_run_log(), PLANNER_LOG + [RESULT]], bucket_exists=True)
    code, evs, _ = copy(api, yes=True)
    buckets = [e for e in evs if e["type"] == "bucket"]
    assert code == Exit.OK and [(b["exists"], b["created"]) for b in buckets] == [(True, False)]
    assert api.bucket_created_after_jobs is None


def test_a_bucket_the_token_cannot_see_stops_before_the_planner():
    """Someone else's private bucket: 404 on read, 409 on create."""
    api = FakeApi([dry_run_log(bucket="error")], bucket_exists=True, bucket_visible=False)
    code, evs, _ = copy(api, yes=True)
    assert code == Exit.AUTH and "your token cannot see it" in evs[-1]["message"]
    assert len(api.jobs) == 1  # the dry-run only


def test_without_yes_nothing_starts_and_nothing_waits():
    api = FakeApi([dry_run_log()])
    code, evs, _ = copy(api)
    assert code == Exit.NOT_STARTED == 4
    assert evs[-1]["code"] == "needs_confirmation" and "--yes" in evs[-1]["hint"]
    assert len(api.jobs) == 1  # the dry-run only


def test_max_cost_guards_the_budget():
    code, evs, _ = copy(FakeApi([dry_run_log()]), yes=True, max_cost=0.001)
    assert code == Exit.NOT_STARTED
    assert evs[-1]["code"] == "over_budget" and evs[-1]["estimate_usd"] == 0.0017
    code, _, _ = copy(FakeApi([dry_run_log(), PLANNER_LOG + [RESULT]]), yes=True, max_cost=1)
    assert code == Exit.OK


def test_a_label_already_running_is_refused():
    api = FakeApi([dry_run_log()], active_label="my-copy")
    code, evs, _ = copy(api, yes=True, label="my-copy")
    assert code == Exit.ALREADY_RUNNING == 6
    assert "hf s3ream attach my-copy" in evs[-1]["hint"] and evs[-1]["run"] == "my-copy"
    assert api.jobs == []


@pytest.mark.parametrize(
    ("api", "kw", "code", "err"),
    [
        (FakeApi([dry_run_log()], can_pay=False), {}, Exit.AUTH, "billing"),
        (FakeApi([dry_run_log(bucket="error")], bucket_exists=True), {}, Exit.AUTH, "bucket"),
        (FakeApi([["ERROR could not list"]]), {}, Exit.SOURCE, "source"),
        (FakeApi([dry_run_log(plan=False)]), {}, Exit.SOURCE, "source"),
        (FakeApi([]), {"label": "bad label!"}, Exit.USAGE, "usage"),
        (FakeApi([]), {"max_cost": 5, "range_gib": 8}, Exit.USAGE, "usage"),
    ],
)
def test_each_failure_has_its_code(api, kw, code, err):
    got, evs, _ = copy(api, yes=True, **kw)
    assert got == code
    assert evs[-1]["type"] == "error" and evs[-1]["code"] == err and evs[-1]["exit_code"] == code
    assert evs[-1]["hint"]


def test_a_plan_set_by_hand_runs_without_estimate():
    code, evs, _ = copy(
        FakeApi([dry_run_log(), PLANNER_LOG + [RESULT]]), yes=True, dry_run=True, range_gib=8,
    )  # fmt: skip
    plan = next(e for e in evs if e["type"] == "plan")
    assert code == Exit.OK and plan["range_gib"] == 8 and plan["usd"] is None


def test_detach_returns_the_commands_to_follow_and_stop():
    api = FakeApi([dry_run_log(), PLANNER_LOG + [RESULT]])
    code, evs, _ = copy(api, yes=True, detach=True, label="nightly")
    assert code == Exit.OK
    d = evs[-1]
    assert d["type"] == "detached" and d["run"] == "nightly"
    assert d["attach"] == "hf s3ream attach nightly" and d["stop"] == "hf s3ream stop nightly"


def test_a_failed_range_fails_the_command():
    failed = RESULT.replace('"completed": 2, "failed": 0', '"completed": 1, "failed": 1')
    code, evs, _ = copy(FakeApi([dry_run_log(), PLANNER_LOG + [failed]]), yes=True)
    assert code == Exit.FAILED and evs[-1]["state"] == "failed" and "--skip-existing" in evs[-1]["resume"]


def test_files_added_to_the_source_during_the_copy_do_not_fail_it():
    """Seen live 2026-11-25: a key written to the source after its range was
    listed. The copy is complete for what it listed; a resume copies the rest."""
    verify = json_line("VERIFY", ok=True, missing=0, short=0, extra=30, raced=0, added=1, outside=0)
    code, evs, _ = copy(FakeApi([dry_run_log(), [*PLANNER_LOG, verify, RESULT]]), yes=True, label="live")
    result = evs[-1]
    assert code == Exit.OK and result["state"] == "completed" and result["verified"] is True
    assert result["added"] == 1 and "--skip-existing" in result["resume"]

    # The status of the ended run says the same, from the planner's log.
    s, buf, _ = session(FakeApi([dry_run_log(), [*PLANNER_LOG, verify, RESULT]]))
    s.copy(Options(source="s3://src/prefix/", dest="alice/dst", yes=True, label="live"))
    assert s.status("live", None) == Exit.OK
    assert events_of(buf.getvalue())[-1]["result"]["added"] == 1

    # Nothing added: no resume to offer.
    _, evs, _ = copy(FakeApi([dry_run_log(), PLANNER_LOG + [RESULT]]), yes=True)
    assert evs[-1]["added"] == 0 and "resume" not in evs[-1]


def test_a_retried_range_is_a_warning():
    log = [*PLANNER_LOG[:3], '{"x":1}', 'COPIER {"idx": 0, "job_id": "c1", "attempt": 2, "prev": "ERROR"}', RESULT]
    _, evs, _ = copy(FakeApi([dry_run_log(), log]), yes=True)
    assert any(e["type"] == "warning" and "attempt 2 of 3" in e["message"] for e in evs)


def test_status_stop_attach_on_a_run():
    api = FakeApi([dry_run_log(), [progress_line(done=1, active=1, bytes_copied=1500, listing_done=True)]])
    copy(api, yes=True, detach=True, label="nightly")
    planner = api.jobs[1]["id"]

    s, buf, _ = session(api)
    assert s.status("nightly", None) == Exit.OK
    st = events_of(buf.getvalue())[-1]
    assert st["type"] == "status" and st["state"] == "copying" and st["planner_job"] == planner
    assert st["progress"]["pct"] == 75.0 and st["result"] is None

    s, buf, _ = session(api)
    assert s.status(planner, None) == Exit.OK  # by Job id too

    s, buf, _ = session(api)
    assert s.stop("nightly", None) == Exit.OK
    stopped = events_of(buf.getvalue())[-1]
    assert stopped["type"] == "stopped" and stopped["left"] == 0 and planner in api.canceled

    s, buf, _ = session(api)
    assert s.stop("nightly", None) == Exit.OK  # idempotent
    assert events_of(buf.getvalue())[-1]["already_ended"] is True

    s, buf, _ = session(api)
    assert s.attach("nightly", None) == Exit.STOPPED  # ended canceled: its result


def test_an_unknown_run_is_exit_7():
    s, _buf, _ = session(FakeApi([]))
    with pytest.raises(hub.Fail) as e:
        s.status("nope", None)
    assert e.value.exit_code == Exit.NOT_FOUND == 7


def test_main_without_a_terminal_speaks_json(capsys):
    code = main(["s3://src/", "alice/dst", "--dry-run"], api=FakeApi([dry_run_log()]))
    assert code == 0
    evs = events_of(capsys.readouterr().out)
    assert types(evs)[-1] == "plan"


def test_main_errors_are_events_with_codes(capsys):
    assert main(["foo", "bar"], api=FakeApi([])) == Exit.USAGE
    ev = events_of(capsys.readouterr().out)[-1]
    assert ev["code"] == "usage" and "s3://" in ev["hint"]


def test_an_image_without_plan_progress_still_shows_the_plan():
    """v0.3.12 prints RANGE and PLAN_DONE, no PLAN_PROGRESS (seen on a real run)."""
    log = [x for x in PLANNER_LOG if not x.startswith("PLAN_PROGRESS")] + [RESULT]
    log = [x.replace('"ranges": 2, "files": 8, "bytes": 2000', '"ranges": 1, "files": 4, "bytes": 1000') for x in log]
    code, evs, _ = copy(FakeApi([dry_run_log(), log]), yes=True)
    progress = [e for e in evs if e["type"] == "progress"]
    assert progress and progress[-1]["ranges"] == 1 and progress[-1]["bytes_planned"] == 1000
    assert code == Exit.OK and evs[-1]["files"] == 4 and evs[-1]["bytes"] == 1000


def test_a_canceled_job_without_end_date_costs_what_is_known():
    """Seen live: a canceled Job can come back with finished_at = None."""
    from datetime import timedelta
    from types import SimpleNamespace

    from conftest import T0

    later = T0 + timedelta(hours=5)
    job = SimpleNamespace(
        started_at=T0, finished_at=None, status=SimpleNamespace(stage="CANCELED"),
        durations=SimpleNamespace(running_secs=30),
    )  # fmt: skip
    assert hub.job_end(job, now=later) == T0 + timedelta(seconds=30)
    job.durations = None  # also seen live
    assert hub.job_end(job, now=later) == T0
    job.status.stage = "RUNNING"
    assert hub.job_end(job, now=later) == later


def test_a_closed_pipe_ends_quietly(monkeypatch, capsys):
    """Seen live: `hf s3ream status RUN --json | head` printed a traceback."""

    class Closed:
        def write(self, _):
            raise BrokenPipeError

        def flush(self):
            raise BrokenPipeError

    import hf_s3ream_cli.main as m
    from hf_s3ream_cli.render import JsonUI

    monkeypatch.setattr(m, "make_ui", lambda json_out, keys_active: JsonUI(out=Closed()))
    assert m.main(["status", "x"], api=FakeApi([])) == 141


def test_the_eta_of_big_files_follows_the_bytes_only():
    """Seen live: big files commit in bursts, and a files-based ETA jumped
    from 98 s to 179 s and back. Small files keep the files-based one."""
    import time as _time

    from hf_s3ream_cli.flow import Follow
    from hf_s3ream_cli.hub import Run

    f = Follow(Run("r", "ns", None), started_epoch=_time.time() - 100)
    snap = {"listing_done": True, "files_planned": 2000, "bytes_planned": 100 * 2**30,
            "bytes_copied": 50 * 2**30, "committed": 10}  # fmt: skip
    f.snap = dict(snap)
    assert 95 <= f.progress()["eta_s"] <= 105  # half the bytes in 100 s: ~100 s left
    f.snap = {**snap, "bytes_planned": 2000 * 2**20, "bytes_copied": 1999 * 2**20}  # 1 MiB files
    assert f.progress()["eta_s"] > 1000  # 10 of 2000 committed in 100 s: commits set the pace


def test_a_bare_bucket_name_reaches_the_jobs_in_full():
    """The binary only reads org/name: `dst` alone is a bucket of the namespace."""
    s, buf, _ = session(FakeApi([dry_run_log()]))
    s.copy(Options(source="s3://src/", dest="dst", dry_run=True))
    assert s.api.jobs[0]["command"][2] == "alice/dst"
    bucket = next(e for e in events_of(buf.getvalue()) if e["type"] == "bucket")
    assert bucket["bucket"] == "alice/dst"


@pytest.mark.parametrize(
    ("log", "cause"),
    [
        (
            [
                "Error: aws-sdk-s3 list_objects_v2 (not retried)",
                "",
                "Caused by:",
                "    0: service error",
                "    1: unhandled error (InvalidAccessKeyId)",
                '    2: Error { code: "InvalidAccessKeyId", message: "The AWS Access Key Id you provided does not '
                'exist in our records.", s3_extended_request_id: "x", aws_request_id: "y" }',
            ],
            "InvalidAccessKeyId: The AWS Access Key Id you provided does not exist in our records.",
        ),
        (
            [
                "Error: aws-sdk-s3 list_objects_v2 (not retried)",
                "Caused by:",
                "    0: service error",
                "    1: NoSuchBucket: The specified bucket does not exist",
            ],
            "NoSuchBucket: The specified bucket does not exist",
        ),
    ],
)
def test_an_unreadable_source_says_why(log, cause):
    """Seen on HF Jobs: the cause was only in the Job's log."""
    code, evs, _ = copy(FakeApi([log]), yes=True)
    err = evs[-1]
    assert code == Exit.SOURCE and err["cause"] == cause and err["message"].endswith(cause)
    assert "huggingface.co/jobs/alice/" in err["hint"]


def test_a_region_not_detected_points_to_aws_region():
    log = ["WARN hf_s3ream::sync: could not auto-detect region for bucket x, assuming us-east-1", "Error: boom"]
    _, evs, _ = copy(FakeApi([log]), yes=True)
    assert "--aws-region" in evs[-1]["hint"]


def test_a_missing_bucket_points_to_its_name_not_the_region():
    """Seen on HF Jobs: the region probe fails too on a missing bucket."""
    log = [
        "WARN hf_s3ream::sync: could not auto-detect region; defaulting to us-east-1",
        "Error: aws-sdk-s3 list_objects_v2 (not retried)",
        "    1: NoSuchBucket: The specified bucket does not exist",
    ]
    _, evs, _ = copy(FakeApi([log]), yes=True)
    assert evs[-1]["hint"].startswith("check the bucket name")


CLAP_ERROR = [
    "error: invalid value '0.2' for '--limit-gib <LIMIT_GIB>': invalid digit found in string",
    "",
    "For more information, try '--help'.",
]


def test_an_option_the_binary_refuses_is_a_usage_error_not_a_source_one():
    """Seen on HF Jobs: `--limit-gib 0.2` was reported as an unreadable source."""
    code, evs, _ = copy(FakeApi([CLAP_ERROR]), yes=True)
    err = evs[-1]
    assert code == Exit.USAGE and err["code"] == "usage"
    assert "invalid value '0.2' for '--limit-gib" in err["message"]
    assert "huggingface.co/jobs/alice/" in err["hint"]


def test_an_option_the_binary_refuses_stops_even_a_plan_set_by_hand():
    api = FakeApi([CLAP_ERROR])
    code, _, _ = copy(api, yes=True, copier_flavor="cpu-basic", range_gib=1, max_inflight=1, timeout_s=60)
    assert code == Exit.USAGE and len(api.jobs) == 1  # no planner


def test_the_jobs_get_the_default_log_filter_or_rust_log(monkeypatch, capsys):
    api = FakeApi([dry_run_log()])
    copy(api, dry_run=True)
    assert api.jobs[0]["env"] == {"RUST_LOG": "hf_s3ream=info,xet_data=warn,xet_client=warn"}

    monkeypatch.setenv("RUST_LOG", "hf_s3ream=info,xet_client=debug")
    api = FakeApi([dry_run_log()])
    assert main(["s3://src/", "alice/dst", "--dry-run"], api=api) == 0
    assert api.jobs[0]["env"] == {"RUST_LOG": "hf_s3ream=info,xet_client=debug"}


def test_an_s3_compatible_endpoint_goes_to_the_jobs(monkeypatch, capsys):
    monkeypatch.setenv("AWS_ENDPOINT_URL", "https://storage.googleapis.com")
    api = FakeApi([dry_run_log()])
    assert main(["s3://src/", "alice/dst", "--dry-run"], api=api) == 0
    assert api.jobs[0]["env"]["AWS_ENDPOINT_URL"] == "https://storage.googleapis.com"
    assert "AWS_ENDPOINT_URL" not in api.jobs[0]["secrets"]

    monkeypatch.setenv("AWS_ALLOW_HTTP", "true")
    api = FakeApi([dry_run_log()])
    assert main(["s3://src/", "alice/dst", "--dry-run"], api=api) == 0
    assert api.jobs[0]["env"]["AWS_ALLOW_HTTP"] == "true"

    monkeypatch.setenv("AWS_ENDPOINT_URL", " ")
    api = FakeApi([dry_run_log()])
    assert main(["s3://src/", "alice/dst", "--dry-run"], api=api) == 0
    assert "AWS_ENDPOINT_URL" not in api.jobs[0]["env"]


def test_progress_tells_running_from_scheduling_copiers():
    from hf_s3ream_cli.flow import Follow

    name, payload = progress_line(active=3, bytes_copied=400).split(" ", 1)
    f = Follow(hub.Run("r", "ns", None), started_epoch=0)
    f.line(f"{name} {json.dumps({**json.loads(payload), 'running': 1, 'scheduling': 2})}")
    p = f.progress()
    assert (p["active"], p["running"], p["scheduling"]) == (3, 1, 2)

    # An older planner gives only `active`.
    f = Follow(hub.Run("r", "ns", None), started_epoch=0)
    f.line(progress_line(active=3, bytes_copied=400))
    p = f.progress()
    assert (p["active"], p["running"], p["scheduling"]) == (3, None, None)
