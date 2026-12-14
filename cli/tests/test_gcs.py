"""gs:// sources: the HMAC key the copy reads them with, and what the Jobs get."""

from __future__ import annotations

import json
import queue
from types import SimpleNamespace

import pytest

from conftest import FakeApi, dry_run_log, events_of, json_ui
from hf_s3ream_cli import hub
from hf_s3ream_cli.events import Exit, Fail
from hf_s3ream_cli.flow import Options, Session

GCS_ID, GCS_SECRET = hub.GCS_HMAC_ID, hub.GCS_HMAC_SECRET


def gcloud(storage=None, returncode=0):
    """A fake `gcloud config list --format=json`, recorded."""
    calls = []

    def run(cmd, **kw):
        calls.append(cmd)
        out = json.dumps({"storage": storage} if storage else {"core": {"account": "me@example.com"}})
        return SimpleNamespace(returncode=returncode, stdout=out, stderr="")

    run.calls = calls
    return run


def no_gcloud(cmd, **kw):
    raise FileNotFoundError(cmd[0])


def test_the_key_comes_from_gcloud_env_names_first():
    run = gcloud({"gs_xml_access_key_id": "GOOG1ECONFIG", "gs_xml_secret_access_key": "c"})
    env = {GCS_ID: "GOOG1EENV", GCS_SECRET: "e", "AWS_ACCESS_KEY_ID": "GOOG1EAWS", "AWS_SECRET_ACCESS_KEY": "a"}
    assert hub.gcs_secrets(False, run=run, env=env) == ({GCS_ID: "GOOG1EENV", GCS_SECRET: "e"}, None)
    assert run.calls == []  # no gcloud call when the env has the key


def test_then_from_the_gcloud_config():
    run = gcloud({"gs_xml_access_key_id": "GOOG1ECONFIG", "gs_xml_secret_access_key": "c"})
    assert hub.gcs_secrets(False, run=run, env={}) == ({GCS_ID: "GOOG1ECONFIG", GCS_SECRET: "c"}, None)
    assert run.calls == [["gcloud", "config", "list", "--format=json"]]


def test_then_from_the_aws_names_with_a_note_but_only_for_a_gcs_key():
    env = {"AWS_ACCESS_KEY_ID": "GOOG1EAWS", "AWS_SECRET_ACCESS_KEY": "a"}
    secrets, note = hub.gcs_secrets(False, run=no_gcloud, env=env)
    assert secrets == {GCS_ID: "GOOG1EAWS", GCS_SECRET: "a"}  # the Jobs get gcloud's names
    assert "AWS_ACCESS_KEY_ID" in note and GCS_ID in note
    # Real AWS keys never go to Google.
    with pytest.raises(Fail) as e:
        hub.gcs_secrets(False, run=gcloud(), env={"AWS_ACCESS_KEY_ID": "AKIAEXAMPLE", "AWS_SECRET_ACCESS_KEY": "s"})
    assert e.value.exit_code == Exit.AUTH and "gcloud storage hmac create" in e.value.hint


def test_a_public_gcs_source_needs_no_key():
    assert hub.gcs_secrets(True, run=no_gcloud, env={}) == ({}, None)


def test_a_broken_gcloud_is_no_key():
    with pytest.raises(Fail):
        hub.gcs_secrets(False, run=gcloud(returncode=1), env={})
    with pytest.raises(Fail):
        hub.gcs_secrets(False, run=no_gcloud, env={GCS_ID: "GOOG1E"})  # half a pair


def copy_gs(api, monkeypatch, source="gs://src/prefix/", **kw):
    monkeypatch.setenv(GCS_ID, "GOOG1EKEY")
    monkeypatch.setenv(GCS_SECRET, "gcs_secret")
    ui, buf = json_ui()
    s = Session(api, ui, queue.Queue(), keys=False, spawn_cancel=lambda ns, j: None)
    s.sweep_every_s = 0
    try:
        code = s.copy(Options(source=source, dest="alice/dst", **kw))
    except Fail as e:
        s.ui.emit(e.event())
        code = int(e.exit_code)
    return code, events_of(buf.getvalue())


def test_a_gs_copy_sends_the_hmac_key_under_gcloud_names_and_no_aws_key(monkeypatch):
    monkeypatch.setenv("AWS_ENDPOINT_URL", "https://example.com")  # for s3:// only
    api = FakeApi([dry_run_log()])
    code, evs = copy_gs(api, monkeypatch, dry_run=True, endpoint="https://example.com")
    assert code == Exit.OK
    job = api.jobs[0]
    assert job["command"][:2] == ["hf-s3ream", "gs://src/prefix/"]
    assert job["secrets"] == {"HF_TOKEN": "hf_fake", GCS_ID: "GOOG1EKEY", GCS_SECRET: "gcs_secret"}
    assert "AWS_ENDPOINT_URL" not in job["env"]
    source = next(e for e in evs if e["type"] == "source")
    assert source["provider"] == "gcs"


def test_aws_region_is_refused_for_a_gs_source(monkeypatch):
    api = FakeApi([dry_run_log()])
    code, evs = copy_gs(api, monkeypatch, extra=("--aws-region", "eu-west-1"))
    assert code == Exit.USAGE and "--aws-region" in evs[-1]["message"] and not api.jobs
    code, _ = copy_gs(FakeApi([dry_run_log()]), monkeypatch, extra=("--aws-region=auto",))
    assert code == Exit.USAGE


def test_another_scheme_is_refused(monkeypatch):
    code, evs = copy_gs(FakeApi([]), monkeypatch, source="gcs://src/prefix/")
    assert code == Exit.USAGE and "gs://bucket/prefix/" in evs[-1]["hint"]


def test_a_gcs_failure_shows_the_binary_explanation(monkeypatch):
    log = [
        "Error: Cloud Storage refused the read: the service account of the HMAC key needs the role "
        "Storage Object Viewer on the bucket",
        "",
        "Caused by:",
        "    0: aws-sdk-s3 list_objects_v2 (not retried)",
        '    1: Error { code: "AccessDenied", message: "Access denied." }',
    ]
    code, evs = copy_gs(FakeApi([log]), monkeypatch, dry_run=True)
    err = evs[-1]
    assert code == Exit.SOURCE and err["message"].endswith("AccessDenied: Access denied.")
    assert err["hint"].startswith("Cloud Storage refused the read")


def test_a_gcs_failure_without_an_explanation_gets_a_generic_hint(monkeypatch):
    log = [
        "Error: list page after 'ABI/2023/001'",
        "",
        "Caused by:",
        "    0: dispatch failure",
        "    1: connection reset by peer",
    ]
    code, evs = copy_gs(FakeApi([log]), monkeypatch, dry_run=True)
    assert code == Exit.SOURCE and evs[-1]["hint"].startswith("check the HMAC key")
    code, evs = copy_gs(FakeApi([log]), monkeypatch, dry_run=True, anonymous=True)
    assert evs[-1]["hint"].startswith("the bucket must allow anonymous reads")
