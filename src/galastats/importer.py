"""Transactional import, history derivation and reconciliation reporting."""

from collections import Counter, defaultdict
from datetime import datetime, timezone
from itertools import groupby
import json
from pathlib import Path
import sqlite3
import uuid

from galastats.adapters.signal import SignalAdapter
from galastats.config import Config, check_output_paths
from galastats.models import Message


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def connect(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path)
    try:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys = ON")
        version = db.execute("PRAGMA user_version").fetchone()[0]
        if version == 0:
            schema = Path(__file__).with_name("schema.sql").read_text(encoding="utf-8")
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT EXISTS(SELECT 1 FROM sqlite_schema)").fetchone()[0]:
                raise ValueError("Cannot initialize a non-empty database with schema version 0.")
            statement = ""
            for character in schema:
                statement += character
                if character == ";" and sqlite3.complete_statement(statement):
                    db.execute(statement)
                    statement = ""
            if statement.strip():
                raise ValueError("Database schema contains an incomplete SQL statement.")
            db.commit()
        elif version in (1, 2):
            if version == 1:
                db.execute("PRAGMA secure_delete = ON")
            db.execute("BEGIN IMMEDIATE")
            if version == 1:
                db.execute("ALTER TABLE messages ADD COLUMN unsupported INTEGER NOT NULL DEFAULT 0")
                db.execute("UPDATE link_previews SET url = NULL")
                db.execute("""CREATE TABLE system_event_details (
                    message_id TEXT NOT NULL REFERENCES messages(id), ordinal INTEGER NOT NULL,
                    event_type TEXT NOT NULL, PRIMARY KEY(message_id, ordinal))""")
            db.execute("""CREATE TABLE system_event_metadata (
                message_id TEXT PRIMARY KEY REFERENCES messages(id), details_json TEXT NOT NULL)""")
            db.execute("""CREATE TABLE sticker_metadata (
                message_id TEXT PRIMARY KEY REFERENCES messages(id), pack_id TEXT, sticker_id INTEGER, emoji TEXT)""")
            db.execute("ALTER TABLE reactions ADD COLUMN source_sort_order TEXT")
            db.execute("PRAGMA user_version = 3")
            db.commit()
            if version == 1:
                try:
                    db.execute("VACUUM")
                except sqlite3.Error as error:
                    raise sqlite3.OperationalError(
                        "Migration to schema version 3 committed, but post-migration VACUUM failed."
                    ) from error
        elif version != 3:
            raise ValueError(f"Unsupported database schema version: {version}.")
    except (sqlite3.Error, OSError, UnicodeError, ValueError):
        try:
            if db.in_transaction:
                db.rollback()
        finally:
            db.close()
        raise
    return db


def _save_identity(db: sqlite3.Connection, adapter: SignalAdapter, identity_id: str) -> None:
    identity = adapter.identities[identity_id]
    db.execute(
        """INSERT INTO platform_identities(id, source_platform, source_identity_id, current_display_name)
           VALUES (?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET
           current_display_name = COALESCE(excluded.current_display_name, platform_identities.current_display_name)""",
        (identity.id, identity.source, identity.source_id, identity.display_name),
    )


def _save_message(db: sqlite3.Connection, adapter: SignalAdapter, message: Message, run_id: str) -> bool:
    identity_ids = {message.sender_id}
    identity_ids.update(message.event_identity_ids)
    if message.quote_author_id:
        identity_ids.add(message.quote_author_id)
    identity_ids.update(r.identity_id for r in message.reactions)
    identity_ids.update(voter for _, votes in message.poll_options for voter, _ in votes)
    for event in message.membership_events:
        identity_ids.update(identity for identity in (event.participant_id, event.actor_id) if identity)
    for identity_id in identity_ids:
        _save_identity(db, adapter, identity_id)
    person = db.execute("SELECT canonical_person_id FROM platform_identities WHERE id=?", (message.sender_id,)).fetchone()[0]
    cursor = db.execute(
        """INSERT INTO messages(
        id, group_id, source_platform, source_chat_id, source_message_id, source_record_identifier,
        sender_platform_identity_id, canonical_person_id, timestamp_utc, original_timestamp, text, message_type, direction,
        is_edited, is_deleted, quote_author_identity_id, quote_timestamp, quote_text, quote_type,
        event_type, poll_question, poll_multiple, import_run_id, unsupported)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(id) DO NOTHING""",
        (message.id, message.group_id, message.source, message.source_chat_id, message.source_message_id,
         message.source_record_identifier, message.sender_id, person, message.timestamp, message.original_timestamp,
         message.text, message.kind, message.direction, message.edited, message.deleted, message.quote_author_id,
         message.quote_timestamp, message.quote_text, message.quote_type, message.event_type, message.poll_question,
         message.poll_multiple, run_id, message.unsupported),
    )
    inserted = bool(cursor.rowcount)
    for i, event_type in enumerate(message.system_event_types):
        db.execute("INSERT INTO system_event_details VALUES (?, ?, ?) ON CONFLICT(message_id, ordinal) DO NOTHING",
                   (message.id, i, event_type))
    if message.event_metadata is not None:
        db.execute("""INSERT INTO system_event_metadata VALUES (?, ?)
                      ON CONFLICT(message_id) DO NOTHING""",
                   (message.id, json.dumps(message.event_metadata, ensure_ascii=False)))
    if message.kind == "sticker":
        db.execute("""INSERT INTO sticker_metadata VALUES (?, ?, ?, ?)
                      ON CONFLICT(message_id) DO NOTHING""",
                   (message.id, message.sticker_pack_id, message.sticker_id, message.sticker_emoji))
    db.execute("UPDATE messages SET unsupported=? WHERE id=?", (message.unsupported, message.id))
    if message.kind != "system" and message.direction in ("incoming", "outgoing"):
        db.execute(
            """INSERT INTO group_membership_observations VALUES (?, ?, 'authorship', ?)
               ON CONFLICT(group_id, identity_id, evidence_type) DO UPDATE SET
               observed_at = MIN(observed_at, excluded.observed_at)""",
            (message.group_id, message.sender_id, message.timestamp),
        )
    for i, item in enumerate(message.attachments):
        db.execute("INSERT INTO attachments VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT(message_id, ordinal) DO NOTHING",
                   (message.id, i, item.source_id, item.kind, item.filename, item.mime_type, item.size))
    for i, item in enumerate(message.revisions):
        db.execute("INSERT INTO message_revisions VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(message_id, ordinal) DO NOTHING",
                   (message.id, i, item.timestamp, item.original_timestamp, item.text, item.direction))
        for j, a in enumerate(item.attachments):
            db.execute("INSERT INTO revision_attachments VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(message_id, revision_ordinal, ordinal) DO NOTHING",
                       (message.id, i, j, a.source_id, a.kind, a.filename, a.mime_type, a.size))
    for i, item in enumerate(message.reactions):
        db.execute("""INSERT INTO reactions VALUES (?, ?, ?, ?, ?, ?)
                      ON CONFLICT(message_id, ordinal) DO UPDATE SET
                      source_sort_order = COALESCE(reactions.source_sort_order, excluded.source_sort_order)""",
                   (message.id, i, item.identity_id, item.value, item.timestamp, item.source_sort_order))
    for i, preview in enumerate(message.link_previews):
        db.execute("INSERT INTO link_previews VALUES (?, ?, ?, ?, ?) ON CONFLICT(message_id, ordinal) DO NOTHING", (message.id, i, *preview))
    for i, (option, votes) in enumerate(message.poll_options):
        db.execute("INSERT INTO poll_options VALUES (?, ?, ?) ON CONFLICT(message_id, ordinal) DO NOTHING", (message.id, i, option))
        for j, (voter, count) in enumerate(votes):
            db.execute("INSERT INTO poll_votes VALUES (?, ?, ?, ?, ?) ON CONFLICT(message_id, option_ordinal, ordinal) DO NOTHING", (message.id, i, j, voter, count))
    for event in message.membership_events:
        db.execute("INSERT INTO group_membership_events VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(id) DO NOTHING",
                   (event.id, message.group_id, event.participant_id, event.kind, event.timestamp,
                    event.actor_id, message.id, event.source_type))
    for event in message.name_events:
        db.execute("INSERT INTO group_name_history VALUES (?, ?, ?, ?, NULL, ?, 'name_change') ON CONFLICT(id) DO NOTHING",
                   (event.id, message.group_id, event.name, event.timestamp, message.id))
    return inserted


def _derive_history(db: sqlite3.Connection, group_id: str) -> None:
    names = db.execute(
        "SELECT id, valid_from FROM group_name_history WHERE group_id=? AND evidence_status='name_change' ORDER BY valid_from, id",
        (group_id,),
    ).fetchall()
    for i, row in enumerate(names):
        tied = ((i > 0 and names[i - 1]["valid_from"] == row["valid_from"])
                or (i + 1 < len(names) and names[i + 1]["valid_from"] == row["valid_from"]))
        until = names[i + 1]["valid_from"] if not tied and i + 1 < len(names) else None
        db.execute("UPDATE group_name_history SET valid_until=? WHERE id=?", (until, row["id"]))
    events = db.execute(
        """SELECT * FROM group_membership_events WHERE group_id=?
           AND participant_platform_identity_id IS NOT NULL ORDER BY event_timestamp, id""", (group_id,)
    ).fetchall()
    snapshots = {
        row[0]: row[1] for row in db.execute(
            "SELECT identity_id, observed_at FROM group_membership_observations WHERE group_id=? AND evidence_type='snapshot'",
            (group_id,),
        )
    }
    per_person = defaultdict(list)
    for event in events:
        per_person[event["participant_platform_identity_id"]].append(event)
    db.execute("DELETE FROM group_membership_periods WHERE group_id=?", (group_id,))
    for identity_id in sorted(set(per_person) | set(snapshots)):
        periods: list[list[str | None]] = []
        current: list[str | None] | None = None
        dated_events = [event for event in per_person[identity_id]
                        if event["event_type"] in ("joined", "added", "left", "removed")]
        timeline = [(timestamp, list(batch)) for timestamp, batch in
                    groupby(dated_events, key=lambda event: event["event_timestamp"])]
        if identity_id in snapshots:
            snapshot_time = snapshots[identity_id]
            if snapshot_time is None:
                if not dated_events:
                    periods.append([None, None, "snapshot_observed", "snapshot_only"])
            elif not any(timestamp == snapshot_time for timestamp, _ in timeline):
                timeline.append((snapshot_time, []))
                timeline.sort(key=lambda entry: entry[0])
        for _, batch in timeline:
            if not batch:
                if current is None:
                    current = [None, None, "snapshot_current", "snapshot_only"]
                    periods.append(current)
                else:
                    current[2] = "snapshot_current"
                    if current[3] == "explicit_event":
                        current[3] = "explicit_event_and_snapshot"
                continue
            if len(batch) > 1:
                if current is None:
                    periods.append([None, None, "unknown", "simultaneous_events"])
                else:
                    current[2] = "unknown"
                    current[3] = "simultaneous_events"
                    current = None
                continue
            event = batch[0]
            kind = event["event_type"]
            if kind in ("joined", "added"):
                if current is None:
                    current = [event["event_timestamp"], None, "open", "explicit_event"]
                    periods.append(current)
                else:
                    current[2] = "unknown"
                    current[3] = "conflicting_events"
            elif kind in ("left", "removed"):
                if current is None:
                    periods.append([None, event["event_timestamp"], "ended", "incomplete_events"])
                else:
                    current[1] = event["event_timestamp"]
                    current[2] = "ended"
                    if current[3] == "snapshot_only":
                        current[3] = "snapshot_and_explicit_event"
                    current = None
        for i, period in enumerate(periods):
            period_id = f"{group_id}:{identity_id}:period:{i}"
            db.execute("INSERT INTO group_membership_periods VALUES (?, ?, ?, ?, ?, ?, ?)",
                       (period_id, group_id, identity_id, *period))


def _report(db: sqlite3.Connection, adapter: SignalAdapter, inserted: int, run_id: str) -> dict:
    reports = []
    for target in adapter.targets:
        group = adapter.groups[target.chat_id]
        rows = db.execute("SELECT * FROM messages WHERE group_id=?", (group.id,)).fetchall()
        kinds = Counter(row["message_type"] for row in rows)
        human = [r for r in rows if r["message_type"] in ("standard", "deleted", "sticker", "poll")
                 and r["direction"] in ("incoming", "outgoing")]
        systems = [r for r in rows if r["message_type"] == "system"]
        event_counts = Counter(row[0] for row in db.execute(
            "SELECT event_type FROM group_membership_events WHERE group_id=?", (group.id,)))
        names = [dict(row) for row in db.execute(
            "SELECT group_name, valid_from, valid_until, evidence_status FROM group_name_history WHERE group_id=? ORDER BY valid_from",
            (group.id,),
        )]
        scalar = lambda sql: db.execute(sql, (group.id,)).fetchone()[0]
        authors = scalar("SELECT COUNT(DISTINCT identity_id) FROM group_membership_observations WHERE group_id=? AND evidence_type='authorship'")
        historical = scalar("SELECT COUNT(DISTINCT participant_platform_identity_id) FROM group_membership_events WHERE group_id=?")
        incomplete = scalar("""SELECT COUNT(DISTINCT participant_platform_identity_id) FROM group_membership_periods
                               WHERE group_id=? AND (joined_at IS NULL OR left_at IS NULL OR evidence_status='conflicting_events')""")
        unidentified_authors = scalar("""SELECT COUNT(DISTINCT o.identity_id) FROM group_membership_observations o
             WHERE o.group_id=? AND o.evidence_type='authorship' AND NOT EXISTS
             (SELECT 1 FROM group_membership_periods p WHERE p.group_id=o.group_id AND p.participant_platform_identity_id=o.identity_id)""")
        reports.append({
            "chat_id": target.chat_id, "current_name": group.current_name, "known_names": target.known_names,
            "known_name_matches_snapshot": group.current_name in target.known_names if target.known_names else None,
            "source_target_records": adapter.target_counts[target.chat_id], "stored_records": len(rows),
            "human_authored": len(human), "system_events": len(systems),
            "other_records": len(rows) - len(human) - len(systems),
            "message_types": dict(kinds), "without_text": sum(r["text"] is None for r in human),
            "with_attachments": scalar("SELECT COUNT(DISTINCT a.message_id) FROM attachments a JOIN messages m ON m.id=a.message_id WHERE m.group_id=?"),
            "with_reactions": scalar("SELECT COUNT(DISTINCT a.message_id) FROM reactions a JOIN messages m ON m.id=a.message_id WHERE m.group_id=?"),
            "edited": sum(r["is_edited"] for r in rows), "deleted": sum(r["is_deleted"] for r in rows),
            "unsupported": sum(r["unsupported"] for r in rows),
            "identities": len({
                r[0] for r in db.execute(
                    """SELECT identity_id FROM group_membership_observations WHERE group_id=?
                       UNION SELECT participant_platform_identity_id FROM group_membership_events
                             WHERE group_id=? AND participant_platform_identity_id IS NOT NULL
                       UNION SELECT actor_platform_identity_id FROM group_membership_events
                             WHERE group_id=? AND actor_platform_identity_id IS NOT NULL
                       UNION SELECT r.identity_id FROM reactions r JOIN messages m ON m.id=r.message_id WHERE m.group_id=?
                       UNION SELECT v.identity_id FROM poll_votes v JOIN messages m ON m.id=v.message_id WHERE m.group_id=?""",
                    (group.id,) * 5)
            }),
            "snapshot_participants": len(set(group.snapshot_members)), "historical_participants": historical,
            "authorship_participants": authors, "name_history": names,
            "name_changes": sum(n["evidence_status"] == "name_change" for n in names),
            "name_history_limitation": (
                None if any(n["evidence_status"] == "name_change" for n in names)
                else "No name-change events were observed; earlier names and dates are unknown."
            ),
            "membership_events": sum(event_counts.values()), "membership_event_types": dict(event_counts),
            "unresolved_membership_events": scalar("SELECT COUNT(*) FROM group_membership_events WHERE group_id=? AND participant_platform_identity_id IS NULL"),
            "membership_periods": scalar("SELECT COUNT(*) FROM group_membership_periods WHERE group_id=?"),
            "participants_with_incomplete_history": incomplete + unidentified_authors,
            "earliest_message": min((r["timestamp_utc"] for r in human), default=None),
            "latest_message": max((r["timestamp_utc"] for r in human), default=None),
            "earliest_group_event": min((r["timestamp_utc"] for r in systems), default=None),
            "latest_group_event": max((r["timestamp_utc"] for r in systems), default=None),
        })
    warnings = [
        f"Known names do not match the snapshot for chat {group['chat_id']}."
        for group in reports if group["known_name_matches_snapshot"] is False
    ]
    if adapter.missing_recipients:
        warnings.append("Some recipient references could not be resolved.")
    if adapter.unmatched_service_ids:
        warnings.append("Some group service identifiers could not be matched to contacts.")
    if any(group["unsupported"] for group in reports):
        warnings.append("Some target records or system-event details are unsupported.")
    return {
        "import_run_id": run_id, "source_platform": "signal",
        "source_records": adapter.total_records, "source_record_types": dict(adapter.source_counts),
        "source_chat_items": adapter.source_counts["chatItem"],
        "target_records_processed": sum(adapter.target_counts[t.chat_id] for t in adapter.targets),
        "new_records_inserted": inserted, "duplicate_source_records": adapter.duplicate_records,
        "unresolved_recipient_ids": len(adapter.missing_recipients),
        "unmatched_group_service_ids": len(adapter.unmatched_service_ids),
        "parsing_errors": 0, "groups": reports,
        "warnings": warnings,
        "limitations": [
            "Snapshot membership, historical events and authorship are distinct evidence.",
            "Self is not automatically merged with an unmatched group service identifier.",
            "Record IDs are stable only for an identical export; cross-export reconciliation is not automatic.",
            "The original source may not contain complete group or participant history.",
        ],
    }


def import_signal(config: Config) -> dict:
    check_output_paths(config)
    if config.report.exists() or config.report.is_symlink():
        raise ValueError("Report output already exists; choose a new report path.")
    adapter = SignalAdapter(config.source, config.targets)
    db = connect(config.database)
    run_id = str(uuid.uuid4())
    target_ids = json.dumps([t.chat_id for t in config.targets])
    try:
        db.execute("INSERT INTO import_runs(id, source_platform, snapshot_id, started_at, input_file, target_group_ids, status) VALUES (?, 'signal', '', ?, ?, ?, 'running')",
                   (run_id, now(), str(config.source), target_ids))
        db.commit()
    except sqlite3.Error:
        db.close()
        raise
    try:
        adapter.scan()
        db.execute("BEGIN")
        db.execute("UPDATE import_runs SET snapshot_id=? WHERE id=?", (adapter.snapshot, run_id))
        for target in config.targets:
            group = adapter.groups[target.chat_id]
            existing = db.execute(
                "SELECT source_record_identifier FROM messages WHERE group_id=? LIMIT 1", (group.id,)
            ).fetchone()
            if existing and not existing[0].startswith(adapter.snapshot + ":"):
                raise ValueError("A different export snapshot already exists for a target group; reconciliation is required.")
            db.execute("""INSERT INTO groups(id, source_platform, source_chat_id, current_name) VALUES (?, ?, ?, ?)
                       ON CONFLICT(id) DO UPDATE SET current_name=excluded.current_name""",
                       (group.id, group.source, group.source_chat_id, group.current_name))
            for identity_id in group.snapshot_members:
                _save_identity(db, adapter, identity_id)
                db.execute("INSERT OR REPLACE INTO group_membership_observations VALUES (?, ?, 'snapshot', ?)",
                           (group.id, identity_id, adapter.snapshot_time))
            if group.current_name is not None:
                db.execute("INSERT OR IGNORE INTO group_name_history VALUES (?, ?, ?, NULL, NULL, NULL, 'snapshot')",
                           (f"{group.id}:{adapter.snapshot}:snapshot", group.id, group.current_name))
        inserted = 0
        for message in adapter.messages():
            inserted += _save_message(db, adapter, message, run_id)
        for mapping in config.identity_mappings:
            row = db.execute("SELECT id FROM platform_identities WHERE source_platform=? AND source_identity_id=?",
                             (mapping.source, mapping.source_identity_id)).fetchone()
            if not row:
                raise ValueError("A configured identity mapping did not match an imported identity.")
            db.execute("""INSERT INTO people(id, display_name) VALUES (?, ?)
                       ON CONFLICT(id) DO UPDATE SET display_name=excluded.display_name""",
                       (mapping.person_id, mapping.display_name))
            db.execute("UPDATE platform_identities SET canonical_person_id=? WHERE id=?", (mapping.person_id, row[0]))
            db.execute("UPDATE messages SET canonical_person_id=? WHERE sender_platform_identity_id=?",
                       (mapping.person_id, row[0]))
        for group in adapter.groups.values():
            _derive_history(db, group.id)
        report = _report(db, adapter, inserted, run_id)
        for group in report["groups"]:
            if group["source_target_records"] != group["stored_records"]:
                raise ValueError("Target source and database record counts do not reconcile.")
        warnings = (sum(group["known_name_matches_snapshot"] is False for group in report["groups"])
                    + report["unresolved_recipient_ids"] + report["unmatched_group_service_ids"]
                    + sum(group["unsupported"] for group in report["groups"]))
        db.execute("""UPDATE import_runs SET completed_at=?, records_processed=?, records_imported=?,
                   warnings=?, status='completed', report_json=? WHERE id=?""",
                   (now(), adapter.total_records, inserted, warnings, json.dumps(report, ensure_ascii=False), run_id))
        db.commit()
    except (ValueError, sqlite3.Error, OSError, TypeError, KeyError, OverflowError):
        db.rollback()
        db.execute("UPDATE import_runs SET completed_at=?, errors=1, status='failed' WHERE id=?", (now(), run_id))
        db.commit()
        raise
    finally:
        db.close()
    config.report.parent.mkdir(parents=True, exist_ok=True)
    with config.report.open("x", encoding="utf-8") as stream:
        stream.write(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    return report
