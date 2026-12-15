"""Portfolio-scoped project writes, using native SDK identity and hashes."""

import base64
import fcntl
import json
import os
import time
from contextlib import contextmanager
from datetime import date, timedelta
from pathlib import Path
from urllib.parse import quote

import requests
from hotglue_singer_sdk.target_sdk.target import SNAPSHOT_DIR, flow_id

from target_asana.client import AsanaRecordSink

PROJECT_FIELDS = "name,team,owner,start_on,due_on,custom_fields.gid,custom_fields.text_value"
TASK_FIELDS = "start_on,due_on,start_at,due_at,assignee"


class ProjectsSink(AsanaRecordSink):
    name = "projects"
    endpoint = "/projects"

    def preprocess_record(self, record, context):
        # Keep externalId in the SDK's record, including its unchanged-input hash.
        for field in (
            "externalId",
            "name",
            "template_gid",
            "team_gid",
            "portfolio_gid",
            "start_on",
            "owner",
            "deal_id_field_gid",
        ):
            if not isinstance(record.get(field), str) or not record[field].strip():
                raise ValueError(f"projects requires nonempty string {field}")
        if record["team_gid"] != self.config["team_gid"]:
            raise ValueError("Record team differs from configured demo team")
        if record["portfolio_gid"] != self.config["portfolio_gid"]:
            raise ValueError("Record portfolio differs from configured demo portfolio")
        if date.fromisoformat(record["start_on"]).isoformat() != record["start_on"]:
            raise ValueError("start_on must be YYYY-MM-DD")
        fields = record.get("custom_fields")
        if not isinstance(fields, dict):
            raise ValueError("custom_fields must be an object")
        if fields.get(record["deal_id_field_gid"]) != record["externalId"]:
            raise ValueError("Deal ID custom field must equal externalId")
        return record

    @contextmanager
    def journal(self):
        """Persist ambiguous creates and absolute update plans, serialized across runs."""
        path = Path(
            self.config.get("journal_path") or Path(SNAPSHOT_DIR) / f"asana_{flow_id}.journal.json"
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(str(path) + ".lock", "a", encoding="utf-8") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            entries = json.loads(path.read_text()) if path.exists() else {}
            remote_url = None
            if os.environ.get("JOB_ID") and not self.config.get("journal_path"):
                # Export runs after Hotglue's normal snapshot upload. Persist the
                # write-ahead log directly before each Asana mutation instead.
                remote_url = (
                    "https://api.hotglue.com/tenant/"
                    f"{quote(os.environ['ENV_ID'], safe='')}/"
                    f"{quote(os.environ['TENANT'], safe='')}/snapshots"
                )
                headers = {"x-api-key": os.environ["API_KEY"]}
                response = requests.request(
                    "GET", remote_url, headers=headers, params={"file": path.name}, timeout=30
                )
                response.raise_for_status()
                data = response.json()["data"]
                entries = json.loads(base64.b64decode(data)) if data else {}

            def save():
                temporary = path.with_name(path.name + ".new")
                fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
                with os.fdopen(fd, "w") as output:
                    json.dump(entries, output)
                    output.flush()
                    os.fsync(output.fileno())
                os.replace(temporary, path)
                directory = os.open(path.parent, os.O_RDONLY)
                try:
                    os.fsync(directory)
                finally:
                    os.close(directory)
                if remote_url:
                    response = requests.request(
                        "POST",
                        remote_url,
                        headers=headers,
                        files={path.name: (path.name, json.dumps(entries), "application/json")},
                        timeout=30,
                    )
                    response.raise_for_status()

            yield entries, save

    def portfolio_projects(self, record):
        return list(self.items(f"/portfolios/{record['portfolio_gid']}/items", PROJECT_FIELDS))

    def deal_id(self, project, record):
        return next(
            (
                field.get("text_value")
                for field in project.get("custom_fields", [])
                if field["gid"] == record["deal_id_field_gid"]
            ),
            None,
        )

    def verify(self, project, record, members):
        if (project.get("team") or {}).get("gid") != record["team_gid"]:
            raise ValueError("Project is not in the configured demo team")
        if project["gid"] not in members:
            raise ValueError("Project is not in the configured demo portfolio")
        if self.deal_id(project, record) != record["externalId"]:
            raise ValueError("Project deal ID does not match externalId")

    def get_project(self, gid):
        return self.api("GET", f"/projects/{gid}", params={"opt_fields": PROJECT_FIELDS})["data"]

    def wait_job(self, job):
        for attempt in range(30):
            result = self.api("GET", f"/jobs/{job}", params={"opt_fields": "status,new_project"})[
                "data"
            ]
            if result["status"] == "succeeded":
                return result["new_project"]["gid"]
            if result["status"] == "failed":
                raise RuntimeError(f"Asana instantiation job {job} failed; inspect journal")
            if attempt < 29:
                time.sleep(2)
        raise TimeoutError(f"Asana instantiation job {job} still pending; resume with same journal")

    def task_plan(self, gid, owner, delta):
        tasks = list(self.items(f"/projects/{gid}/tasks", TASK_FIELDS))
        seen = set()
        plan = []
        while tasks:
            task = tasks.pop()
            tid = task["gid"]
            if tid in seen:
                continue
            seen.add(tid)
            payload = {"assignee": owner}
            for field in ("start_on", "due_on", "start_at", "due_at"):
                if field.endswith("_on") and task.get(field.replace("_on", "_at")):
                    continue  # Asana forbids setting date-only and timestamp together.
                if task.get(field) and delta:
                    value = task[field]
                    # Preserve timestamps/time zones verbatim except the calendar date.
                    payload[field] = (
                        date.fromisoformat(value[:10]) + timedelta(days=delta)
                    ).isoformat() + value[10:]
            plan.append([tid, payload])
            tasks.extend(self.items(f"/tasks/{tid}/subtasks", TASK_FIELDS))
        return plan

    def upsert_record(self, record, context):
        key = json.dumps(
            [
                record["team_gid"],
                record["portfolio_gid"],
                record["deal_id_field_gid"],
                record["externalId"],
            ]
        )
        with self.journal() as (entries, save):
            pending = entries.get(key)
            # Finish an interrupted absolute plan before applying a newer input.
            if pending and pending.get("plan"):
                self.finish_plan(pending, record)
                del entries[key]
                save()
                pending = None
            projects = self.portfolio_projects(record)
            members = {project["gid"] for project in projects}
            matches = [p for p in projects if self.deal_id(p, record) == record["externalId"]]
            if len(matches) > 1:
                raise ValueError("Ambiguous deal ID in demo portfolio")
            gid = record.get("id")
            if gid and matches and str(gid) != matches[0]["gid"]:
                raise ValueError("SDK identity conflicts with portfolio deal ID")
            gid = str(gid) if gid else (matches[0]["gid"] if matches else None)
            if gid and pending and pending.get("gid") and gid != pending["gid"]:
                raise ValueError("Pending creation conflicts with resolved project identity")
            created = False
            if not gid:
                if pending is None:
                    # Write intent BEFORE the non-idempotent POST. A lost response
                    # must block a fresh create, even in the next process.
                    pending = entries[key] = {"intent": True}
                    save()
                    job = self.api(
                        "POST",
                        f"/project_templates/{record['template_gid']}/instantiateProject",
                        {
                            "name": record["name"],
                            "team": record["team_gid"],
                            "privacy_setting": "private",
                            "is_strict": True,
                            "requested_dates": [{"gid": "1", "value": record["start_on"]}],
                        },
                    )["data"]["gid"]
                    pending["job"] = job
                    save()
                if not pending.get("job") and not pending.get("gid"):
                    raise RuntimeError(
                        "Uncertain template POST outcome; inspect Asana and journal before retrying"
                    )
                if not pending.get("gid"):
                    pending["gid"] = self.wait_job(pending["job"])
                    save()
                gid = pending["gid"]
                created = True
                project = self.get_project(gid)
                if (project.get("team") or {}).get("gid") != record["team_gid"]:
                    raise ValueError("New template project is outside demo team")
                if gid not in members:
                    self.api(
                        "POST", f"/portfolios/{record['portfolio_gid']}/addItem", {"item": gid}
                    )
                # The journal proves this is our newly instantiated project.
            else:
                project = self.get_project(gid)
                self.verify(project, record, members)
            start = project.get("start_on")
            if not start:
                raise ValueError("Project lacks start_on; cannot preserve template duration")
            delta = (date.fromisoformat(record["start_on"]) - date.fromisoformat(start)).days
            payload = {
                "name": record["name"],
                "owner": record["owner"],
                "custom_fields": record["custom_fields"],
                "start_on": record["start_on"],
            }
            if project.get("due_on"):
                payload["due_on"] = (
                    date.fromisoformat(project["due_on"]) + timedelta(days=delta)
                ).isoformat()
            entries[key] = {
                "gid": gid,
                "plan": {"tasks": self.task_plan(gid, record["owner"], delta), "project": payload},
                "created": created,
            }
            save()
            self.finish_plan(entries[key], record, allow_new=created)
            del entries[key]
            save()
            return gid, True, {} if created else {"is_updated": True}

    def finish_plan(self, pending, record, allow_new=False):
        gid = pending["gid"]
        project = self.get_project(gid)
        projects = self.portfolio_projects(record)
        members = {p["gid"] for p in projects}
        matches = [p for p in projects if self.deal_id(p, record) == record["externalId"]]
        if len(matches) > 1 or (matches and matches[0]["gid"] != gid):
            raise ValueError("Ambiguous or conflicting deal ID during plan recovery")
        if record.get("id") and str(record["id"]) != gid:
            raise ValueError("SDK identity conflicts with pending update plan")
        if allow_new or pending.get("created"):
            if (project.get("team") or {}).get("gid") != record["team_gid"] or gid not in members:
                raise ValueError("New project moved outside configured demo scope")
            if self.deal_id(project, record) not in (None, "", record["externalId"]):
                raise ValueError("New project deal ID changed outside this target")
        else:
            self.verify(project, record, members)
        for tid, payload in pending["plan"]["tasks"]:
            self.api("PUT", f"/tasks/{tid}", payload)
        # Update project dates LAST. Persisted absolute task dates make interrupted
        # updates replayable without applying the day delta twice.
        self.api("PUT", f"/projects/{gid}", pending["plan"]["project"])
