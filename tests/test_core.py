"""Exercise real Singer ingestion and SDK bookmarks against an in-memory Asana."""

import base64
import json
from copy import deepcopy
from datetime import date, timedelta
from io import StringIO
from pathlib import Path
from types import SimpleNamespace

import hotglue_singer_sdk.target_sdk.target as sdk_target
import pytest
import requests

from target_asana.target import TargetAsana


class Response:
    def __init__(self, data, status=200, headers=None, next_page=None):
        self.data = {"data": deepcopy(data), "next_page": next_page}
        self.status_code = status
        self.ok = status < 400
        self.headers = headers or {}

    def json(self):
        return self.data

    def raise_for_status(self):
        if not self.ok:
            raise requests.HTTPError(str(self.status_code))


class Asana:
    def __init__(self):
        self.projects = {}
        self.tasks = {}
        self.members = set()
        self.children = {}
        self.job_status = "succeeded"
        self.lose_create = False
        self.lose_portfolio_add = False
        self.reject_writes = False
        self.interrupt_task = None
        self.rate_limits = []
        self.requests = []
        self.remote_journal = None

    def request(self, method, url, json=None, params=None, **kwargs):
        if url.startswith("https://api.hotglue.com/tenant/"):
            if method == "POST":
                self.remote_journal = next(iter(kwargs["files"].values()))[1].encode()
                return Response(None)
            return Response(
                base64.b64encode(self.remote_journal).decode() if self.remote_journal else None
            )
        path = url.split("/api/1.0")[1]
        data = (json or {}).get("data")
        self.requests.append((method, path, deepcopy(data)))
        if self.reject_writes and method != "GET":
            raise AssertionError("Unchanged input must not write")
        if self.rate_limits:
            return Response(None, 429, {"Retry-After": self.rate_limits.pop(0)})
        if path == "/portfolios/portfolio/items":
            projects = [self.projects[gid] for gid in sorted(self.members)]
            # Force two pages; recovery must examine the second page too.
            if projects and not (params or {}).get("offset"):
                return Response([], next_page={"offset": "second"})
            return Response(projects)
        if path == "/project_templates/template/instantiateProject":
            assert method == "POST"
            assert set(data) == {"name", "team", "privacy_setting", "is_strict", "requested_dates"}
            assert data["requested_dates"][0]["gid"] == "1"
            start = date.fromisoformat(data["requested_dates"][0]["value"])
            gid = "project-" + str(len(self.projects) + 1)
            self.job_project = gid
            self.projects[gid] = {
                "gid": gid,
                "name": data["name"],
                "team": {"gid": data["team"]},
                "start_on": str(start),
                "due_on": str(start + timedelta(days=37)),
                "custom_fields": [],
            }
            self.tasks = {
                "task": {
                    "gid": "task",
                    "start_on": str(start + timedelta(days=2)),
                    "due_on": str(start + timedelta(days=7)),
                },
                "subtask": {"gid": "subtask", "due_on": str(start + timedelta(days=4))},
                "nested": {"gid": "nested", "due_on": None},
            }
            self.children = {"task": ["subtask"], "subtask": ["nested"]}
            if self.lose_create:
                raise requests.ReadTimeout("lost POST response")
            return Response({"gid": "job"})
        if path == "/jobs/job":
            return Response({"status": self.job_status, "new_project": {"gid": self.job_project}})
        if path == "/portfolios/portfolio/addItem":
            self.members.add(data["item"])
            if self.lose_portfolio_add:
                self.lose_portfolio_add = False
                raise requests.ReadTimeout("lost portfolio response")
            return Response({})
        parts = path.strip("/").split("/")
        if parts[0] == "projects":
            project = self.projects[parts[1]]
            if len(parts) == 3:
                return Response([self.tasks["task"]])
            if method == "PUT":
                assert set(data) <= {"name", "owner", "custom_fields", "start_on", "due_on"}
                project.update({k: v for k, v in data.items() if k != "custom_fields"})
                project["custom_fields"] = [
                    {"gid": k, "text_value": v} for k, v in data["custom_fields"].items()
                ]
            return Response(project)
        if parts[0] == "tasks":
            if len(parts) == 3:
                return Response([self.tasks[gid] for gid in self.children.get(parts[1], [])])
            assert method == "PUT"
            self.tasks[parts[1]].update(data)
            if self.interrupt_task == parts[1]:
                self.interrupt_task = None
                raise requests.ReadTimeout("lost task PUT response")
            return Response(self.tasks[parts[1]])
        raise AssertionError((method, path, data))


@pytest.fixture
def run(monkeypatch):
    # All scratch and simulated state stay in the designated orb backup tree.
    import tempfile

    root = Path(__file__).resolve().parents[4] / ".amp/in/orb-backup"
    root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=root) as temporary:
        directory = Path(temporary)
        monkeypatch.setattr(sdk_target, "SNAPSHOT_DIR", str(directory))
        monkeypatch.setattr(sdk_target, "flow_id", "test")
        monkeypatch.setattr("target_asana.sinks.SNAPSHOT_DIR", str(directory))
        monkeypatch.setattr("target_asana.sinks.flow_id", "test")
        monkeypatch.setattr(
            sdk_target.SignalListenerThread, "run", lambda self: self.shutdown_event.wait()
        )
        api = Asana()
        monkeypatch.setattr(requests, "request", api.request)
        monkeypatch.setattr("target_asana.client.time", SimpleNamespace(sleep=lambda seconds: None))
        monkeypatch.setattr("target_asana.sinks.time", SimpleNamespace(sleep=lambda seconds: None))

        def ingest(record, snapshot=None, previous=None, repeat=False, hosted=False):
            snapshot_path = directory / "projects_test.snapshot.csv"
            if snapshot:
                snapshot_path.write_text("InputId,RemoteId\n" + snapshot + "\n")
            elif snapshot_path.exists():
                snapshot_path.unlink()
            config = {
                "access_token": "test-only",
                "team_gid": "team",
                "portfolio_gid": "portfolio",
            }
            if hosted:
                for name, value in {
                    "JOB_ID": "test-job",
                    "ENV_ID": "test-env",
                    "TENANT": "test-tenant",
                    "API_KEY": "test-only",
                }.items():
                    monkeypatch.setenv(name, value)
                # Each hosted job starts without the prior process's local files.
                (directory / "asana_test.journal.json").unlink(missing_ok=True)
            else:
                config["journal_path"] = str(directory / "journal.json")
            target = TargetAsana(config=config)
            target.incremental_target_state_path = str(directory / "previous.json")
            if previous:
                Path(target.incremental_target_state_path).write_text(json.dumps(previous))
            elif Path(target.incremental_target_state_path).exists():
                Path(target.incremental_target_state_path).unlink()
            messages = [
                {
                    "type": "SCHEMA",
                    "stream": "projects",
                    "key_properties": ["externalId"],
                    "schema": {
                        "type": "object",
                        "properties": {
                            k: {"type": "object" if isinstance(v, dict) else "string"}
                            for k, v in record.items()
                        },
                    },
                },
                {"type": "RECORD", "stream": "projects", "record": deepcopy(record)},
            ]
            if repeat:
                messages.append(deepcopy(messages[-1]))
            target.listen(StringIO("\n".join(json.dumps(m) for m in messages) + "\n"))
            return deepcopy(target._latest_state)

        yield api, ingest


def record(**changes):
    return {
        "externalId": "deal-42",
        "name": "Onboarding",
        "template_gid": "template",
        "team_gid": "team",
        "portfolio_gid": "portfolio",
        "start_on": "2027-02-03",
        "owner": "owner-a",
        "deal_id_field_gid": "deal-field",
        "custom_fields": {"deal-field": "deal-42", "amount-field": 12.75},
        **changes,
    }


def bookmark(state):
    return state["bookmarks"]["projects"][-1]


def test_hosted_lost_create_response_blocks_new_job_without_local_journal(run):
    api, ingest = run
    api.lose_create = True
    first = ingest(record(), hosted=True)
    assert first["summary"]["projects"]["fail"] == 1
    second = ingest(record(), hosted=True)
    assert second["summary"]["projects"]["fail"] == 1
    assert "Uncertain template POST outcome" in bookmark(second)["error"]
    assert len(api.projects) == 1


def test_create_snapshot_update_and_unchanged(run):
    api, ingest = run
    state = ingest(record(), repeat=True)
    assert bookmark(state)["id"] == "project-1"
    assert bookmark(state)["externalId"] == "deal-42"
    assert bookmark(state)["success"] is True
    assert state["summary"]["projects"]["existing"] == 1
    assert api.members == {"project-1"}
    assert api.projects["project-1"]["due_on"] == "2027-03-12"
    assert all(task["assignee"] == "owner-a" for task in api.tasks.values())
    changed = record(start_on="2027-02-13", owner="owner-b", name="Updated")
    updated = ingest(changed, snapshot="deal-42,project-1")
    assert bookmark(updated)["id"] == "project-1"
    assert updated["summary"]["projects"]["updated"] == 1
    assert api.projects["project-1"]["due_on"] == "2027-03-22"
    assert api.tasks["task"]["start_on"] == "2027-02-15"
    assert api.tasks["task"]["due_on"] == "2027-02-20"
    assert api.tasks["subtask"]["due_on"] == "2027-02-17"
    assert api.tasks["nested"]["due_on"] is None
    assert all(task["assignee"] == "owner-b" for task in api.tasks.values())
    before = deepcopy(api.projects), deepcopy(api.tasks)
    api.reject_writes = True
    skipped = ingest(changed, snapshot="deal-42,project-1", previous=updated)
    assert bookmark(skipped)["success"] is True
    assert skipped["summary"]["projects"]["fail"] == 0
    assert skipped["summary"]["projects"]["updated"] == 1
    assert (api.projects, api.tasks) == before
    assert len(api.projects) == 1


def test_missing_snapshot_recovers_by_deal_id_not_name(run):
    api, ingest = run
    ingest(record())
    recovered = ingest(record(name="A completely different name", start_on="2027-01-30"))
    assert bookmark(recovered)["id"] == "project-1"
    assert len(api.projects) == 1
    assert api.tasks["subtask"]["due_on"] == "2027-02-03"
    assert api.projects["project-1"]["due_on"] == "2027-03-08"


@pytest.mark.parametrize("conflict", ["team", "portfolio", "deal", "ambiguous"])
def test_existing_identity_scope_guards(run, conflict):
    api, ingest = run
    ingest(record())
    if conflict == "team":
        api.projects["project-1"]["team"] = {"gid": "unrelated"}
    elif conflict == "portfolio":
        api.members.clear()
    elif conflict == "deal":
        api.projects["project-1"]["custom_fields"] = []
    else:
        api.projects["other"] = {**deepcopy(api.projects["project-1"]), "gid": "other"}
        api.members.add("other")
    before = deepcopy(api.projects), deepcopy(api.tasks)
    failed = ingest(record(name="Do not write"), snapshot="deal-42,project-1")
    assert bookmark(failed)["success"] is False
    assert failed["summary"]["projects"]["fail"] == 1
    assert (api.projects, api.tasks) == before


def test_same_name_is_not_identity_and_missing_state_ambiguity_fails(run):
    api, ingest = run
    ingest(record())
    api.projects["project-1"]["custom_fields"] = []
    unrelated = deepcopy(api.projects["project-1"])
    created = ingest(record())
    assert bookmark(created)["id"] == "project-2"
    assert api.projects["project-1"] == unrelated
    api.projects["project-1"]["custom_fields"] = deepcopy(
        api.projects["project-2"]["custom_fields"]
    )
    before = deepcopy(api.projects), deepcopy(api.tasks)
    failed = ingest(record())
    assert bookmark(failed)["success"] is False
    assert (api.projects, api.tasks) == before


def test_timestamp_tasks_and_owner_only_changes(run):
    api, ingest = run
    ingest(record())
    api.tasks["task"]["due_at"] = "2027-02-10T15:30:00.000Z"
    changed = record(start_on="2027-02-06")
    assert bookmark(ingest(changed))["success"] is True
    assert api.tasks["task"]["due_at"] == "2027-02-13T15:30:00.000Z"
    # Date-only due_on must not be sent alongside due_at.
    assert api.tasks["task"]["due_on"] == "2027-02-10"
    before = {gid: {k: v for k, v in t.items() if k != "assignee"} for gid, t in api.tasks.items()}
    assert bookmark(ingest({**changed, "owner": "owner-c"}))["success"] is True
    assert all(t["assignee"] == "owner-c" for t in api.tasks.values())
    assert {
        gid: {k: v for k, v in t.items() if k != "assignee"} for gid, t in api.tasks.items()
    } == before


def test_lost_portfolio_add_response_resumes_without_duplicate(run):
    api, ingest = run
    api.lose_portfolio_add = True
    failed = ingest(record())
    assert bookmark(failed)["success"] is False
    assert api.members == {"project-1"}
    resumed = ingest(record(), previous=failed)
    assert bookmark(resumed)["success"] is True
    assert bookmark(resumed)["id"] == "project-1"
    assert len(api.projects) == 1


def test_lost_create_response_blocks_duplicate_across_runs(run):
    api, ingest = run
    api.lose_create = True
    failed = ingest(record())
    assert bookmark(failed)["success"] is False
    api.lose_create = False
    retry = ingest(record(), previous=failed)
    assert bookmark(retry)["success"] is False
    assert "Uncertain" in bookmark(retry)["error"]
    assert len(api.projects) == 1


def test_interrupted_date_shift_replays_absolute_dates(run):
    api, ingest = run
    ingest(record())
    api.interrupt_task = "subtask"
    changed = record(start_on="2027-02-13")
    failed = ingest(changed, snapshot="deal-42,project-1")
    assert bookmark(failed)["success"] is False
    retried = ingest(changed, snapshot="deal-42,project-1", previous=failed)
    assert bookmark(retried)["success"] is True
    assert api.tasks["task"]["due_on"] == "2027-02-20"
    assert api.tasks["subtask"]["due_on"] == "2027-02-17"
    assert api.projects["project-1"]["due_on"] == "2027-03-22"


@pytest.mark.parametrize("status", ["in_progress", "failed"])
def test_jobs_are_bounded_and_resumable(run, status):
    api, ingest = run
    api.job_status = status
    failed = ingest(record())
    assert bookmark(failed)["success"] is False
    assert len(api.projects) == 1
    api.job_status = "succeeded"
    resumed = ingest(record(), previous=failed)
    assert bookmark(resumed)["success"] is True
    assert len(api.projects) == 1


def test_missing_external_id_rejected_before_writes(run):
    api, ingest = run
    source = record()
    del source["externalId"]
    failed = ingest(source)
    assert bookmark(failed)["success"] is False
    assert not api.projects


def test_rate_limit_budget_and_retry_after(run, monkeypatch):
    api, ingest = run
    delays = []
    monkeypatch.setattr("target_asana.client.time", SimpleNamespace(sleep=delays.append))
    api.rate_limits = ["3", "2"]
    assert bookmark(ingest(record()))["success"] is True
    assert delays == [3, 2]
    api.rate_limits = ["0"] * 4
    failed = ingest(record(name="changed"))
    assert bookmark(failed)["success"] is False
    assert len(api.projects) == 1
