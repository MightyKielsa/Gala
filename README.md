# GalaStats

GalaStats imports a private Signal Desktop JSONL export into a source-independent
SQLite dataset. The goal is to support future cross-platform historical analysis;
Messenger import, analytics and the website are not implemented.

## Setup

Use Python 3.12 or newer:

```powershell
python -m pip install -e ".[test]"
Copy-Item config.example.toml config.toml
python -m galastats.cli --help
python -m pytest -q
```

Edit `config.toml` to set the target chat ID and, optionally, known group names.
Place the export at `raw\main.jsonl`, or set `source_file` in the local
`config.toml`. Paths in configuration are relative to the working directory.
The default database and report are under `processed\`. The repository's `raw\`,
`processed\`, SQLite files, virtual environments and local `config.toml` are
ignored by Git. Custom source, report or configuration paths outside those
locations are not necessarily ignored; check them before using Git. Do not commit
or share private exports, databases, reports or local config.
The database contains private messages and participant information; protect it
with appropriate filesystem permissions.

## Configuration and commands

The configured Signal chat ID, not the group name, selects records. A known
name is used only for a comparison with the snapshot.
Add enabled `[[target_groups]]` entries in the local config to import other
Signal groups. Each entry has `source = "signal"`, `chat_id`, `known_names` and
`enabled`. Commands accept `--config`, `--source`, `--database`,
`--report-path`, `--log-level` and repeatable `--chat-id` overrides. If
`--config` is omitted, the CLI loads `config.toml` from the working directory
when present.
When using `--chat-id`, known-name comparisons are not configured.

```powershell
python -m galastats.cli list-groups --config config.toml
python -m galastats.cli validate-signal --config config.toml
python -m galastats.cli import-signal --config config.toml
python -m galastats.cli report --config config.toml
python -m galastats.cli show-group-history --config config.toml
python -m galastats.cli show-membership-history --config config.toml
```

These commands output JSON. Group names and identity identifiers in command
output and the report are private; no command prints message bodies. Validation
checks JSON and target metadata; the import additionally parses target items.
The report compares source and stored target counts and includes source facts
alongside derived history statistics. A name discrepancy is a warning, not a
reason to reject a chat ID. Imports refuse to overwrite existing report paths,
including on reimport: select a new `--report-path` each time. The report file is
created exclusively after the database transaction commits; a report-write
failure is returned as an error and the import can be rerun with a new path.

Inspect the database locally using a SQLite client, for example:

```sql
SELECT source_chat_id, COUNT(*) FROM messages GROUP BY source_chat_id;
SELECT message_type, COUNT(*) FROM messages GROUP BY message_type;
PRAGMA foreign_key_check;
```

Avoid displaying or sharing rows containing private text. `messages` includes
system events as well as human-authored records; use `message_type` and
`direction` when counting messages.

### Explicit identity mappings

There is no automatic name-based merging. To link an imported identity to a
canonical person, find its `source_platform` and `source_identity_id` in
`platform_identities`, then add an entry to the **local** config:

```toml
[[identity_mappings]]
source = "signal"
source_identity_id = "replace-with-the-exact-local-source-identity-id"
person_id = "example-person"
display_name = "Example"
```

Rerun the import to apply mappings. Multiple identities can use the same
`person_id`; an unknown identity makes the import fail rather than guessing.
An identity without a Signal ACI is scoped to the immutable export snapshot.
The self recipient is not automatically equated with an unmatched group service ID.

## Architecture and data semantics

`src\galastats\adapters\` translates source records to typed canonical models;
`importer.py` stores those models and derives history; `schema.sql` defines the
versioned SQLite schema. A future adapter can implement the base interface
without making the canonical message model depend on Signal JSON.

The adapter scans the JSONL twice so metadata can follow messages. Only the
selected chats' items are imported. Unknown message or group-update types remain
represented by an unsupported record and are counted. Invalid target records
abort the transaction with a line number, not message content. Each
group-change update must contain exactly one event; ambiguous updates fail
the import rather than collapsing events. Name updates lacking a name are
retained as unsupported system events.
All persisted source metadata is allowlisted: account and group secrets, attachment locator
keys, credentials and phone numbers are not copied. Link-preview URLs are not
stored because they can contain credentials. Attachment files are not copied.
Source text, filenames, display names and other deliberately retained metadata
may themselves contain private information.

Database initialization rejects non-empty unversioned databases. The legacy
version-1 migration removes stored link-preview URLs because they may contain
credentials. It enables SQLite secure deletion and then runs `VACUUM` after the
schema transaction commits to remove remnants. SQLite cannot run `VACUUM` inside
a transaction; if it fails, the migration is already committed and the error
reports that fact. `VACUUM` can change implicit row IDs. Protect database
backups and SQLite journal files as private data too.
Opening a version-2 database with the current importer upgrades its schema to
version 3; back up the database privately before upgrading. Existing messages
are preserved. Reimporting the same snapshot with a new report path backfills
system-event and sticker metadata and reaction sort orders.

Signal has no observed top-level message ID. A message occurrence is identified
by the SHA-256 fingerprint of the complete immutable input and its line number.
This distinguishes identical records and gives identical IDs on a repeat import.
Reimporting the same snapshot restores missing dependent rows without duplicating
existing ones. It does not repair modified existing rows.
The fingerprint is private provenance. A changed or reordered export produces a
different snapshot; importing it into a database already containing the same
target group is rejected until a cross-export reconciliation strategy exists.
This avoids silently merging or duplicating records. Group chat IDs and recipient
IDs are scoped to this local Signal export/account, not assumed universal.

`group_name_history` stores name changes with source event and timestamp, and a
separate snapshot observation with unknown start/end. An event's end is inferred
only from a later observed name-change timestamp; it is not evidence that no
unexported changes occurred.

`group_membership_events` preserves explicit joins, additions, departures,
removals and invitations. `group_membership_observations` distinguishes current
snapshot membership from message authorship. `group_membership_periods` derives
periods from explicit events and snapshots, retaining unknown dates and marking
conflicting or simultaneous evidence. Snapshot evidence is placed at the backup
timestamp; where the timestamp is absent or simultaneous with a membership
event, it remains a separate observation rather than establishing event order.
Snapshot-derived status is evidence as of that snapshot, not proof of present
membership. Authorship alone is not treated as an exact joining date.
Missing or truncated history cannot establish a full membership timeline.
Membership observations are identified by their group, identity and evidence
type, not SQLite's implicit rowid. Reimport can replace snapshot observations
and change their rowids without changing their stored fields. The membership
history CLI orders observations by rowid, so their display order can change;
rowids must not be used as stable identifiers or as historical ordering.

Signal revision text and revision attachment metadata are retained, but
revision-specific quote, reaction and link-preview history is not currently
reconstructed. Quotes retain their author, timestamp and text without asserting
a target match. Sticker pack IDs, sticker IDs and emoji are retained when
available, but sticker pack keys are not. Reaction sort order is retained;
unknown reaction fields, including removal semantics, are rejected rather than
misclassified.

System-event metadata retains allowlisted call IDs, states, read flags, source
and UTC call times, call participants, pin targets and simple-update types.
Group-update metadata includes known names, descriptions and updaters; explicit
membership evidence remains in its dedicated tables. Unsupported details are
flagged and omitted rather than copied wholesale, as raw details may contain
credentials. Metadata identity references are JSON fields, not enforced foreign
keys. The raw export remains the source of evidence for omitted details.
Historical participant display names are not reconstructed. Imported timestamps are UTC;
calendar reporting must select an explicit display timezone.
