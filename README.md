# target-asana (HGI-11878)

Python **3.10**, generated from the cached Hotglue target cookiecutter. Uses
`hotglue-singer-sdk==1.0.56`, native `InputId`/`RemoteId` snapshots and unchanged
successful-record hashing. No secondary identity map or custom hash algorithm.

## Install and invoke

```sh
uv venv --python 3.10 --seed .venv
uv pip install --python .venv/bin/python -e . pytest ruff
.venv/bin/target-asana --config /secure/config.json < /secure/data.singer > /secure/state.json
.venv/bin/python -m pytest -q
.venv/bin/ruff check .
```

Entry point: `target_asana.target:TargetAsana.cli`. Only stream: **`projects`**.
Use a Singer SCHEMA declaring every input property and `key_properties: ["externalId"]`.
Declare `start_on` as a plain string (not a datetime-formatted property).

## Required config

| Key | Meaning |
| --- | --- |
| `access_token` | Asana PAT, sent as Bearer token; no OAuth refresh required. |
| `team_gid` | Approved demo-created team; input team must match. |
| `portfolio_gid` | Approved demo-created portfolio; input portfolio must match. |
| `journal_path` | Optional local override for the private journal. Defaults to `asana_<FLOW>.journal.json` in the SDK snapshot directory. |

The Linux file-locked, atomic journal is a **write-ahead safety log**, not a replacement
for SDK snapshots. Preserve it across retries/jobs and use one shared path for concurrent
local processes. Different machines require a single writer/shared locking filesystem;
do not run independent writers with separate journals. It can contain source IDs and
project/task payloads, so keep its parent directory private. Never delete an unresolved
journal entry just to retry a create.

Hosted demo jobs must run sequentially. With `JOB_ID` set and no `journal_path`
override, the target reads and writes its journal through Hotglue's tenant snapshot
API before each Asana mutation. The normal ETL snapshot upload happens before export,
so placing a local file in that directory alone would lose interrupted-write recovery.
The runtime must provide `API_KEY`, `ENV_ID`, `TENANT` and `FLOW`; snapshot API failures
block Asana writes. An uncertain template POST still requires operator reconciliation.
This is a supervised sandbox demo, not a multi-writer production target.

## Required record

`externalId` (nonempty string HubSpot deal ID), `name`, `template_gid`, `team_gid`,
`portfolio_gid`, `start_on` (`YYYY-MM-DD`), `owner` (Asana user gid),
`custom_fields` (object of Asana field gid to typed API value), `deal_id_field_gid`.
The deal-ID custom field must be text and its value **must equal `externalId`**.
Values such as numeric amounts and enum-option gids are passed through unchanged.
The template must expose start-date requested parameter gid `1` and derive a project
start/due date. Template duration is read from the instantiated project, never hardcoded.
An optional SDK-resolved `id` identifies an existing destination project.
Only explicit Asana fields enter HTTP payloads; all internal identity/template/scope
fields stay out of project/task PUT payloads. `externalId` remains in SDK state.

## Behavior and safety

* With no SDK ID, paginate **only this portfolio** and match its custom deal ID,
  never the project name. Multiple matches fail without writing.
* Before updating an existing project, verify its team, portfolio membership and exact
  custom deal ID, even when its ID came from a snapshot.
* Create via `instantiateProject` with requested date gid `1`; poll at most 30 times
  with two-second waits (HTTP requests have 30-second timeouts), add to portfolio,
  then update owner/custom fields. All tasks and recursively nested subtasks receive
  the selected owner. Completed tasks are not filtered out.
* Changed input uses PUT to the resolved project. A start-date delta shifts every
  existing task/subtask date, preserving offsets and project duration; undated tasks
  stay undated. Journaled absolute PUT plans prevent double-shifting after partial failure.
* HTTP 429 gets at most three retries, honoring numeric/date `Retry-After`; waits over
  120 seconds fail instead of retrying early. There are no network/5xx automatic retries.
  Neither template POST nor portfolio POST is blindly replayed after network failure.
* A lost template POST response leaves an intent entry and **blocks further creates**.
  An operator must inspect the remote job/project before continuing. A known job ID
  resumes polling on the next run. A lost portfolio-add response is checked by fetching
  actual membership on the next run. A failed job is never recreated automatically.
* Missing snapshots can recover only already-tagged portfolio projects. An uncertain,
  not-yet-tagged create requires the preserved journal/operator inspection. If the journal
  is lost, stop and inspect; do not start another create.

For native snapshots, set `FLOW` and `SNAPSHOT_DIR` **before process startup** and supply
`projects_<FLOW>.snapshot.csv` (or parquet) with `InputId` and `RemoteId`. The SDK also
loads successful hashes from its incremental target state file; failed records remain
retryable. A nonzero `summary.projects.fail` means a failed job even if CLI exit is zero.

## Validation boundary

Tests use the public `TargetAsana.listen` Singer interface and mocked HTTP, covering
create, snapshot update, unchanged skip, missing-state reconciliation with pagination,
scope/ambiguity rejection, dynamic task/subtask dates, partial-update recovery, ambiguous
create, bounded job polling and rate limits. Local sandbox validation also exercised
the actual Singer interface to create and update a template project, shift task/subtask
dates and recover identity without snapshots. Hosted validation is tracked separately.
