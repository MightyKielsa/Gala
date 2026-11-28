import json
import os
import shutil
import sqlite3
import subprocess
import sys
from dataclasses import replace
from pathlib import Path

import pytest

import galastats.importer as importer
from galastats.config import Config, IdentityMapping, Target, check_output_paths, load_config
from galastats.cli import main
from galastats.importer import connect, import_signal


def fixture_records():
    def item(time, payload, author="1", direction="incoming"):
        return {"chatItem": {"chatId": "fixture-chat", "authorId": author, "dateSent": str(time),
                             direction: {}, **payload}}

    secret = "PRIVATE_SECRET_MUST_NOT_BE_STORED"
    standard = item(1000, {"standardMessage": {
        "text": {"body": "synthetic message"},
        "attachments": [{"clientUuid": "fixture-attachment", "pointer": {
            "contentType": "image/png", "fileName": "example.png",
            "locatorInfo": {"size": 20, "key": secret, "localKey": secret}}}],
        "reactions": [{"authorId": "2", "emoji": "👍", "sentTimestamp": "1100"}],
        "quote": {"authorId": "1", "targetSentTimestamp": "900", "type": "NORMAL"},
        "linkPreview": [{"url": "https://example.invalid/?token=" + secret, "title": "test"}],
    }, "revisions": [{"chatId": "fixture-chat", "authorId": "1", "dateSent": "900", "incoming": {},
                        "standardMessage": {"text": {"body": "earlier"}}}]})
    def event(time, kind, body):
        return item(time, {"updateMessage": {"groupChange": {"updates": [{kind: body}]}}},
                    author="2", direction="directionless")

    return [
        {"version": "1", "backupTimeMs": "10000", "mediaRootBackupKey": secret},
        standard,
        standard,
        event(2000, "groupMemberJoinedUpdate", {"newMemberAci": "aci-member"}),
        event(3000, "groupNameUpdate", {"newGroupName": "old name"}),
        event(4000, "groupMemberLeftUpdate", {"aci": "aci-member"}),
        event(5000, "groupMemberJoinedUpdate", {"newMemberAci": "aci-member"}),
        event(6000, "groupNameUpdate", {"newGroupName": "new name"}),
        item(7000, {"remoteDeletedMessage": {}}, "2", "outgoing"),
        item(8000, {"poll": {"question": "synthetic poll", "allowMultiple": True,
                             "options": [{"option": "yes", "votes": [{"voterId": "1", "voteCount": 1}]}]}},
             "2", "outgoing"),
        {"chatItem": {"chatId": "other", "authorId": "1", "dateSent": "1",
                      "incoming": {}, "standardMessage": {"text": {"body": "excluded"}}}},
        {"account": {"profileKey": secret, "svrPin": secret, "givenName": "Account owner"}},
        {"recipient": {"id": "1", "contact": {"aci": "aci-member", "profileGivenName": "Alice",
                                                    "profileKey": secret, "e164": secret}}},
        {"recipient": {"id": "2", "self": {}}},
        {"recipient": {"id": "3", "group": {"masterKey": secret, "snapshot": {
            "title": {"title": "new name"}, "inviteLinkPassword": secret,
            "members": [{"userId": "aci-member", "role": "DEFAULT"},
                        {"userId": "unresolved-self-like", "role": "DEFAULT"}]}}}},
        {"chat": {"id": "fixture-chat", "recipientId": "3"}},
    ]


def setup(tmp_path: Path):
    source = tmp_path / "raw" / "main.jsonl"
    source.parent.mkdir()
    source.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in fixture_records()), encoding="utf-8")
    return Config(source, tmp_path / "processed" / "db.sqlite", tmp_path / "processed" / "report.json",
                  (Target("fixture-chat", ("new name",)),), "INFO")


def test_loads_local_config_and_respects_explicit_config(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    assert load_config(None).targets == ()
    (tmp_path / "config.toml").write_text(
        '[[target_groups]]\nsource = "signal"\nchat_id = "local-chat"\n', encoding="utf-8"
    )
    explicit = tmp_path / "other.toml"
    explicit.write_text(
        '[[target_groups]]\nsource = "signal"\nchat_id = "explicit-chat"\n', encoding="utf-8"
    )
    assert load_config(None).targets == (Target("local-chat"),)
    assert load_config(explicit).targets == (Target("explicit-chat"),)


def test_cli_accepts_explicit_chat_without_config(tmp_path, monkeypatch, capsys):
    config = setup(tmp_path)
    monkeypatch.chdir(tmp_path)
    assert main(["validate-signal", "--source", str(config.source), "--chat-id", "fixture-chat"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["targets"][0]["chat_id"] == "fixture-chat"
    assert main(["validate-signal", "--source", str(config.source)]) == 1
    assert "Configure at least one enabled Signal target or provide --chat-id" in capsys.readouterr().err
    assert main(["list-groups", "--source", str(config.source)]) == 0
    assert len(json.loads(capsys.readouterr().out)) == 1


def test_import_history_privacy_and_idempotence(tmp_path):
    config = setup(tmp_path)
    original = config.source.read_bytes()
    report = import_signal(config)
    group = report["groups"][0]
    assert group["source_target_records"] == group["stored_records"] == 9
    assert report["new_records_inserted"] == 9
    assert report["duplicate_source_records"] == 1
    assert group["name_changes"] == 2
    assert group["membership_event_types"] == {"joined": 2, "left": 1}
    assert group["known_name_matches_snapshot"]
    with sqlite3.connect(config.database) as db:
        assert db.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 9
        assert db.execute("SELECT COUNT(DISTINCT id) FROM messages").fetchone()[0] == 9
        assert db.execute("SELECT COUNT(*) FROM reactions").fetchone()[0] == 2
        assert db.execute("SELECT COUNT(*) FROM attachments").fetchone()[0] == 2
        assert db.execute("SELECT COUNT(*) FROM message_revisions").fetchone()[0] == 2
        assert db.execute("SELECT COUNT(*) FROM poll_votes").fetchone()[0] == 1
        assert db.execute("SELECT COUNT(*) FROM system_event_details").fetchone()[0] == 5
        assert db.execute("SELECT COUNT(*) FROM link_previews WHERE url IS NOT NULL").fetchone()[0] == 0
        periods = db.execute("""SELECT joined_at, left_at, status FROM group_membership_periods
                                WHERE participant_platform_identity_id='signal:aci:aci-member'
                                ORDER BY joined_at""").fetchall()
        assert len(periods) == 2
        assert periods[0][0].endswith("02.000Z") and periods[0][1].endswith("04.000Z")
        assert periods[1][0].endswith("05.000Z") and periods[1][1] is None
        assert periods[1][2] == "snapshot_current"
        assert db.execute("SELECT COUNT(*) FROM people").fetchone()[0] == 0
        assert db.execute("SELECT COUNT(*) FROM platform_identities WHERE current_display_name='Account owner'").fetchone()[0] == 1
        dump = "\n".join(db.iterdump())
        assert "PRIVATE_SECRET_MUST_NOT_BE_STORED" not in dump
        assert "excluded" not in dump
    assert "PRIVATE_SECRET_MUST_NOT_BE_STORED" not in config.report.read_text(encoding="utf-8")
    second = import_signal(replace(config, report=config.report.with_name("second-report.json")))
    assert second["new_records_inserted"] == 0
    assert second["groups"][0]["stored_records"] == 9
    assert config.source.read_bytes() == original


def test_invalid_target_rolls_back_without_contents_in_error(tmp_path):
    config = setup(tmp_path)
    records = fixture_records()
    records[1]["chatItem"]["dateSent"] = "synthetic private message content"
    config.source.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    with pytest.raises(ValueError) as error:
        import_signal(config)
    assert "synthetic private message content" not in str(error.value)
    with sqlite3.connect(config.database) as db:
        assert db.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 0
        assert db.execute("SELECT status, errors FROM import_runs").fetchone() == ("failed", 1)


def test_changed_snapshot_is_rejected_and_raw_outputs_protected(tmp_path):
    config = setup(tmp_path)
    import_signal(config)
    config.source.write_text(config.source.read_text(encoding="utf-8") + "{}\n", encoding="utf-8")
    with pytest.raises(ValueError, match="different export snapshot"):
        import_signal(replace(config, report=config.report.with_name("second-report.json")))
    with sqlite3.connect(config.database) as db:
        assert db.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 9
    bad = Config(config.source, config.source.parent / "data.sqlite", config.report, config.targets, "INFO")
    with pytest.raises(ValueError, match="source directory"):
        check_output_paths(bad)


def test_existing_report_path_is_never_overwritten(tmp_path):
    config = setup(tmp_path)
    original = b"unrelated file contents\x00"
    config.report.parent.mkdir()
    config.report.write_bytes(original)
    with pytest.raises((ValueError, FileExistsError), match="report|Report"):
        import_signal(config)
    assert config.report.read_bytes() == original
    assert not config.database.exists()


def test_existing_report_rejection_leaves_database_and_report_unchanged(tmp_path):
    config = setup(tmp_path)
    import_signal(config)
    database_before = config.database.read_bytes()
    report_before = config.report.read_bytes()
    with pytest.raises(ValueError, match="Report output already exists"):
        import_signal(config)
    assert config.database.read_bytes() == database_before
    assert config.report.read_bytes() == report_before


def test_symlink_report_path_is_never_overwritten(tmp_path):
    config = setup(tmp_path)
    original = b"unrelated file contents\x00"
    target = tmp_path / "existing.txt"
    target.write_bytes(original)
    config.report.parent.mkdir()
    try:
        config.report.symlink_to(target)
    except OSError as error:
        pytest.skip(f"Symlink creation unavailable: {error}")
    with pytest.raises((ValueError, FileExistsError), match="report|Report"):
        import_signal(config)
    assert target.read_bytes() == original
    assert config.report.is_symlink()
    assert not config.database.exists()


def test_hardlinked_report_path_is_never_overwritten(tmp_path):
    config = setup(tmp_path)
    target = tmp_path / "existing.txt"
    original = b"unrelated file contents\x00"
    target.write_bytes(original)
    config.report.parent.mkdir()
    try:
        config.report.hardlink_to(target)
    except OSError as error:
        pytest.skip(f"Hardlink creation unavailable: {error}")
    with pytest.raises(ValueError, match="Report"):
        import_signal(config)
    assert target.read_bytes() == original
    assert config.report.read_bytes() == original
    assert not config.database.exists()


def test_report_created_after_preflight_is_not_overwritten(tmp_path, monkeypatch):
    config = setup(tmp_path)
    config.report.parent.mkdir()
    original = b"concurrent file contents"
    make_report = importer._report

    def create_competing_file(*args):
        result = make_report(*args)
        config.report.write_bytes(original)
        return result

    monkeypatch.setattr(importer, "_report", create_competing_file)
    with pytest.raises(FileExistsError):
        import_signal(config)
    assert config.report.read_bytes() == original
    with sqlite3.connect(config.database) as db:
        assert db.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 9


def test_new_and_existing_database_schema(tmp_path):
    path = tmp_path / "new.sqlite"
    with connect(path) as db:
        version = db.execute("PRAGMA user_version").fetchone()[0]
        assert version == 3
        db.execute("INSERT INTO people VALUES ('synthetic-person', 'Example', NULL)")
    db.close()
    with connect(path) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == version
        assert db.execute("SELECT COUNT(*) FROM people").fetchone()[0] == 1
    db.close()


def test_nonempty_version_zero_database_is_rejected_without_changes(tmp_path):
    path = tmp_path / "unknown.sqlite"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE unrelated (value TEXT)")
        db.execute("INSERT INTO unrelated VALUES ('preserved')")
    before = path.read_bytes()
    with pytest.raises(ValueError, match="non-empty.*version 0"):
        connect(path)
    assert path.read_bytes() == before
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT value FROM unrelated").fetchone()[0] == "preserved"


def create_v1_database(path, *, broken=False):
    with sqlite3.connect(path) as db:
        db.executescript("""
            CREATE TABLE messages (id TEXT PRIMARY KEY);
            CREATE TABLE link_previews (url TEXT, title TEXT);
            CREATE TABLE people (id TEXT PRIMARY KEY);
            CREATE TABLE reactions (message_id TEXT, ordinal INTEGER, identity_id TEXT, value TEXT, timestamp_utc TEXT);
            INSERT INTO messages VALUES ('synthetic-message');
            INSERT INTO people VALUES ('synthetic-person');
            INSERT INTO link_previews VALUES ('https://example.invalid/?token=synthetic', 'synthetic');
            PRAGMA user_version = 1;
        """)
        if broken:
            db.execute("CREATE TABLE system_event_details (sentinel TEXT)")


def test_migration_from_v1_preserves_data_and_redacts_preview_urls(tmp_path):
    path = tmp_path / "old.sqlite"
    create_v1_database(path)
    db = connect(path)
    try:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 3
        assert db.execute("SELECT id, unsupported FROM messages").fetchone()[:] == ("synthetic-message", 0)
        assert db.execute("SELECT url, title FROM link_previews").fetchone()[:] == (None, "synthetic")
        assert db.execute("SELECT COUNT(*) FROM people").fetchone()[0] == 1
    finally:
        db.close()


def test_failed_migration_rolls_back_and_releases_database(tmp_path):
    path = tmp_path / "broken.sqlite"
    create_v1_database(path, broken=True)
    with pytest.raises(sqlite3.OperationalError):
        connect(path)
    with sqlite3.connect(path, timeout=1) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 1
        assert db.execute("SELECT url FROM link_previews").fetchone()[0] == "https://example.invalid/?token=synthetic"
        assert [row[1] for row in db.execute("PRAGMA table_info(messages)")] == ["id"]
        db.execute("INSERT INTO people VALUES ('still-writable')")


def test_failed_new_schema_rolls_back_and_releases_database(tmp_path, monkeypatch):
    path = tmp_path / "new-broken.sqlite"
    read_text = Path.read_text

    def broken_schema(self, *args, **kwargs):
        if self.name == "schema.sql":
            return "CREATE TABLE partial (id TEXT); INVALID SQL;"
        return read_text(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", broken_schema)
    with pytest.raises(sqlite3.OperationalError):
        connect(path)
    with sqlite3.connect(path, timeout=1) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 0
        assert db.execute("SELECT COUNT(*) FROM sqlite_master WHERE name='partial'").fetchone()[0] == 0
        db.execute("CREATE TABLE still_writable (id TEXT)")


def test_vacuum_failure_reports_committed_migration(tmp_path, monkeypatch):
    path = tmp_path / "old.sqlite"
    create_v1_database(path)
    real_connect = sqlite3.connect

    class VacuumFailure(sqlite3.Connection):
        def execute(self, sql, *args):
            if sql == "VACUUM":
                raise sqlite3.OperationalError("synthetic vacuum failure")
            return super().execute(sql, *args)

    monkeypatch.setattr(importer.sqlite3, "connect",
                        lambda db_path: real_connect(db_path, factory=VacuumFailure))
    with pytest.raises(sqlite3.OperationalError, match="committed.*VACUUM failed"):
        connect(path)
    with real_connect(path, timeout=1) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 3
        assert db.execute("SELECT url, title FROM link_previews").fetchone() == (None, "synthetic")
        db.execute("INSERT INTO people VALUES ('still-writable')")


def test_future_database_version_is_rejected_without_changes(tmp_path):
    path = tmp_path / "future.sqlite"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE sentinel (value TEXT)")
        db.execute("INSERT INTO sentinel VALUES ('preserved')")
        db.execute("PRAGMA user_version = 999")
    before = path.read_bytes()
    with pytest.raises(ValueError, match="Unsupported database schema version"):
        connect(path)
    assert path.read_bytes() == before


def test_system_event_metadata_preserves_source_fields(tmp_path):
    config = setup(tmp_path)
    records = fixture_records()
    events = [
        {"groupCall": {"callId": "synthetic-call", "state": "ACCEPTED", "read": True,
                       "startedCallTimestamp": "11000", "endedCallTimestamp": "12000",
                       "startedCallRecipientId": "1", "ringerRecipientId": "2"}},
        {"pinMessage": {"authorId": "1", "targetSentTimestamp": "1234"}},
        {"simpleUpdate": {"type": "SYNTHETIC_UPDATE"}},
        {"groupChange": {"updates": [{"groupDescriptionUpdate": {
            "newDescription": "synthetic description", "updaterAci": "aci-member"}}]}},
    ]
    for index, event in enumerate(events):
        records.insert(1, {"chatItem": {"chatId": "fixture-chat", "authorId": "2",
                                       "dateSent": str(13000 + index), "directionless": {},
                                       "updateMessage": event}})
    config.source.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    import_signal(config)
    with sqlite3.connect(config.database) as db:
        rows = db.execute("""SELECT m.event_type, e.details_json FROM system_event_metadata e
                             JOIN messages m ON m.id=e.message_id
                             WHERE m.original_timestamp IN ('13000','13001','13002','13003')""").fetchall()
        details = {kind: json.loads(data) for kind, data in rows}
        assert details["groupCall"] == {
            "call_id": "synthetic-call", "state": "ACCEPTED", "read": True,
            "started_at_original": "11000", "started_at_utc": "1970-01-01T00:00:11.000Z",
            "ended_at_original": "12000", "ended_at_utc": "1970-01-01T00:00:12.000Z",
            "started_by_identity_id": "signal:aci:aci-member",
            "ringer_identity_id": next(identity for identity in (
                row[0] for row in db.execute("SELECT id FROM platform_identities")
            ) if ":recipient:2" in identity),
        }
        assert details["pinMessage"] == {
            "target_author_identity_id": "signal:aci:aci-member",
            "target_timestamp_original": "1234", "target_timestamp_utc": "1970-01-01T00:00:01.234Z",
        }
        assert details["simpleUpdate"] == {"type": "SYNTHETIC_UPDATE"}
        assert details["groupChange"] == {"updates": [{
            "type": "groupDescriptionUpdate", "updater_identity_id": "signal:aci:aci-member",
            "new_description": "synthetic description",
        }]}


def test_v2_upgrade_reimport_backfills_event_details_without_duplicates(tmp_path):
    config = setup(tmp_path)
    records = fixture_records()
    records[1]["chatItem"]["standardMessage"]["reactions"][0]["sortOrder"] = "42"
    records.insert(1, {"chatItem": {"chatId": "fixture-chat", "authorId": "2", "dateSent": "12000",
                                   "directionless": {}, "updateMessage": {"simpleUpdate": {"type": "SYNTHETIC"}}}})
    records.insert(1, {"chatItem": {"chatId": "fixture-chat", "authorId": "1", "dateSent": "13000",
                                   "incoming": {}, "stickerMessage": {"sticker": {"packId": "synthetic-pack"}}}})
    config.source.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    first = import_signal(config)
    with sqlite3.connect(config.database) as db:
        message_id = db.execute("SELECT id FROM messages WHERE message_type='standard' LIMIT 1").fetchone()[0]
        db.execute("INSERT INTO link_previews VALUES (?, 99, ?, 'synthetic', NULL)",
                   (message_id, "https://example.invalid/synthetic"))
        db.execute("DROP TABLE system_event_metadata")
        db.execute("DROP TABLE sticker_metadata")
        db.execute("ALTER TABLE reactions DROP COLUMN source_sort_order")
        db.execute("PRAGMA user_version=2")
    db = connect(config.database)
    try:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 3
        assert db.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == first["new_records_inserted"]
        assert db.execute("SELECT url FROM link_previews WHERE ordinal=99").fetchone()[0] == "https://example.invalid/synthetic"
    finally:
        db.close()
    again = import_signal(replace(config, report=config.report.with_name("second-report.json")))
    assert again["new_records_inserted"] == 0
    with sqlite3.connect(config.database) as db:
        assert db.execute("SELECT COUNT(*) FROM system_event_metadata").fetchone()[0] == 6
        assert db.execute("SELECT COUNT(*) FROM sticker_metadata WHERE pack_id='synthetic-pack'").fetchone()[0] == 1
        assert db.execute("SELECT COUNT(*) FROM reactions WHERE source_sort_order='42'").fetchone()[0] == 2
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []


def test_v2_upgrade_failure_rolls_back_all_schema_changes(tmp_path):
    path = tmp_path / "v2-conflict.sqlite"
    with sqlite3.connect(path) as db:
        db.executescript("""
            CREATE TABLE messages (id TEXT PRIMARY KEY);
            CREATE TABLE reactions (message_id TEXT, ordinal INTEGER);
            CREATE TABLE system_event_metadata (sentinel TEXT);
            INSERT INTO messages VALUES ('preserved');
            PRAGMA user_version = 2;
        """)
    with pytest.raises(sqlite3.OperationalError):
        connect(path)
    with sqlite3.connect(path, timeout=1) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 2
        assert db.execute("SELECT id FROM messages").fetchone()[0] == "preserved"
        assert db.execute("SELECT COUNT(*) FROM sqlite_schema WHERE name='sticker_metadata'").fetchone()[0] == 0
        assert [row[1] for row in db.execute("PRAGMA table_info(reactions)")] == ["message_id", "ordinal"]
        db.execute("INSERT INTO messages VALUES ('still-writable')")


def test_unknown_system_details_are_not_silently_claimed_as_supported(tmp_path):
    config = setup(tmp_path)
    records = fixture_records()
    records.insert(1, {"chatItem": {"chatId": "fixture-chat", "authorId": "2", "dateSent": "12000",
                                   "directionless": {}, "updateMessage": {"simpleUpdate": {
                                       "type": "SYNTHETIC", "unknown": "PRIVATE_SECRET_MUST_NOT_BE_STORED"}}}})
    config.source.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    import_signal(config)
    with sqlite3.connect(config.database) as db:
        unsupported, details = db.execute("""SELECT m.unsupported, e.details_json FROM messages m
                    JOIN system_event_metadata e ON e.message_id=m.id WHERE m.original_timestamp='12000'""").fetchone()
        assert unsupported == 1
        assert json.loads(details) == {"type": "SYNTHETIC"}
        assert "PRIVATE_SECRET_MUST_NOT_BE_STORED" not in "\n".join(db.iterdump())


def test_sticker_and_reaction_source_metadata(tmp_path):
    config = setup(tmp_path)
    records = fixture_records()
    records[1]["chatItem"]["standardMessage"]["reactions"][0]["sortOrder"] = "42"
    records.insert(1, {"chatItem": {"chatId": "fixture-chat", "authorId": "1", "dateSent": "12000",
                                   "incoming": {}, "stickerMessage": {"sticker": {
                                       "packId": "synthetic-pack", "packKey": "PRIVATE_SECRET_MUST_NOT_BE_STORED",
                                       "stickerId": 7, "emoji": "test", "data": {"contentType": "image/webp"}}}}})
    records.insert(1, {"chatItem": {"chatId": "fixture-chat", "authorId": "1", "dateSent": "13000",
                                   "incoming": {}, "stickerMessage": {}}})
    config.source.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    import_signal(config)
    with sqlite3.connect(config.database) as db:
        rows = db.execute("""SELECT m.original_timestamp, s.pack_id, s.sticker_id, s.emoji
                             FROM sticker_metadata s JOIN messages m ON m.id=s.message_id
                             ORDER BY m.original_timestamp""").fetchall()
        assert rows == [("12000", "synthetic-pack", 7, "test"), ("13000", None, None, None)]
        assert db.execute("SELECT COUNT(*) FROM reactions WHERE source_sort_order='42'").fetchone()[0] == 2
        assert "PRIVATE_SECRET_MUST_NOT_BE_STORED" not in "\n".join(db.iterdump())


@pytest.mark.parametrize("case", ["null_item", "list_item", "null_message", "invalid_timestamp",
                                "bad_attachment", "null_direction", "missing_author",
                                "null_recipient", "private_backup_timestamp", "missing_chat_id",
                                "null_group_snapshot", "bad_preview"])
def test_malformed_records_fail_cleanly_without_partial_import(tmp_path, case):
    config = setup(tmp_path)
    records = fixture_records()
    item = records[1]["chatItem"]
    if case == "null_item":
        records[1]["chatItem"] = None
    elif case == "list_item":
        records[1]["chatItem"] = []
    elif case == "null_message":
        item["standardMessage"] = None
    elif case == "invalid_timestamp":
        item["dateSent"] = []
    elif case == "bad_attachment":
        item["standardMessage"]["attachments"] = ["PRIVATE_SECRET_MUST_NOT_BE_STORED"]
    elif case == "null_direction":
        item["incoming"] = None
    elif case == "null_recipient":
        records[-4]["recipient"] = None
    elif case == "private_backup_timestamp":
        records[0]["backupTimeMs"] = "PRIVATE_SECRET_MUST_NOT_BE_STORED"
    elif case == "missing_chat_id":
        del item["chatId"]
    elif case == "null_group_snapshot":
        records[-2]["recipient"]["group"]["snapshot"] = None
    elif case == "bad_preview":
        item["standardMessage"]["linkPreview"] = ["PRIVATE_SECRET_MUST_NOT_BE_STORED"]
    else:
        del item["authorId"]
    config.source.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    with pytest.raises(ValueError) as error:
        import_signal(config)
    assert "PRIVATE_SECRET_MUST_NOT_BE_STORED" not in str(error.value)
    with sqlite3.connect(config.database, timeout=1) as db:
        assert db.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 0
        assert db.execute("SELECT COUNT(*) FROM groups").fetchone()[0] == 0
        assert db.execute("SELECT status FROM import_runs").fetchone()[0] == "failed"


def test_missing_contact_metadata_remains_unknown(tmp_path):
    config = setup(tmp_path)
    records = fixture_records()
    records[-4]["recipient"]["contact"] = None
    config.source.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    report = import_signal(config)
    assert report["unmatched_group_service_ids"] >= 1
    with sqlite3.connect(config.database) as db:
        identity = db.execute("""SELECT current_display_name, canonical_person_id FROM platform_identities
                                 WHERE source_identity_id LIKE '%:recipient:1'""").fetchone()
        assert identity == (None, None)


def test_null_message_text_and_quote_fields_remain_unknown(tmp_path):
    config = setup(tmp_path)
    records = fixture_records()
    body = records[1]["chatItem"]["standardMessage"]
    body["text"] = None
    body["quote"] = {"authorId": None, "targetSentTimestamp": None, "text": None}
    config.source.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    import_signal(config)
    with sqlite3.connect(config.database) as db:
        rows = db.execute("""SELECT text, quote_author_identity_id, quote_timestamp, quote_text FROM messages
                             WHERE original_timestamp='1000'""").fetchall()
        assert rows == [(None, None, None, None), (None, None, None, None)]


def test_malformed_json_is_reported_without_source_content(tmp_path):
    config = setup(tmp_path)
    with config.source.open("a", encoding="utf-8") as stream:
        stream.write('{"PRIVATE_SECRET_MUST_NOT_BE_STORED":\n')
    with pytest.raises(ValueError, match="Invalid JSON at source line") as error:
        import_signal(config)
    assert "PRIVATE_SECRET_MUST_NOT_BE_STORED" not in str(error.value)
    with sqlite3.connect(config.database) as db:
        assert db.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 0
        assert db.execute("SELECT status FROM import_runs").fetchone()[0] == "failed"


def test_cli_error_does_not_expose_invalid_timestamp_contents(tmp_path, monkeypatch, capsys):
    config = setup(tmp_path)
    records = fixture_records()
    records[0]["backupTimeMs"] = "PRIVATE_SECRET_MUST_NOT_BE_STORED"
    config.source.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    assert main(["validate-signal", "--source", str(config.source), "--chat-id", "fixture-chat"]) == 1
    error = capsys.readouterr().err
    assert "Invalid backup timestamp at source line 1" in error
    assert "PRIVATE_SECRET_MUST_NOT_BE_STORED" not in error


def test_chat_id_not_name_controls_group_filtering(tmp_path):
    config = setup(tmp_path)
    records = fixture_records()
    records.append({"recipient": {"id": "9", "group": {
        "snapshot": {"title": {"title": "new name"}, "members": []}}}})
    records.append({"chat": {"id": "other", "recipientId": "9"}})
    config.source.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    import_signal(config)
    with sqlite3.connect(config.database) as db:
        assert db.execute("SELECT source_chat_id FROM groups").fetchall() == [("fixture-chat",)]
        assert db.execute("SELECT DISTINCT source_chat_id FROM messages").fetchall() == [("fixture-chat",)]
        assert "excluded" not in "\n".join(db.iterdump())


def test_display_names_do_not_merge_identities_and_reimport_updates_name(tmp_path):
    config = setup(tmp_path)
    records = fixture_records()
    records[-4]["recipient"]["contact"]["profileGivenName"] = "First"
    records.insert(-1, {"recipient": {"id": "4", "contact": {"aci": "aci-member", "profileGivenName": "Shared"}}})
    records.insert(-1, {"recipient": {"id": "5", "contact": {"aci": "aci-other", "profileGivenName": "Shared"}}})
    records.insert(-1, {"recipient": {"id": "6", "contact": {"aci": "aci-empty", "profileGivenName": ""}}})
    records[-5]["recipient"]["group"]["snapshot"]["members"].extend(
        [{"userId": "aci-other"}, {"userId": "aci-empty"}]
    )
    config.source.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    config = replace(config, identity_mappings=(IdentityMapping("signal", "aci:aci-member", "person-1", "Example"),))
    import_signal(config)
    with sqlite3.connect(config.database) as db:
        rows = db.execute("""SELECT source_identity_id, current_display_name, canonical_person_id
                             FROM platform_identities WHERE source_identity_id IN
                             ('aci:aci-member','aci:aci-other','aci:aci-empty') ORDER BY source_identity_id""").fetchall()
        assert rows == [("aci:aci-empty", None, None), ("aci:aci-member", "Shared", "person-1"),
                        ("aci:aci-other", "Shared", None)]
        db.execute("UPDATE platform_identities SET current_display_name='Earlier' WHERE source_identity_id='aci:aci-member'")
    second = import_signal(replace(config, report=config.report.with_name("second-report.json")))
    assert second["new_records_inserted"] == 0
    with sqlite3.connect(config.database) as db:
        assert db.execute("""SELECT current_display_name, canonical_person_id FROM platform_identities
                             WHERE source_identity_id='aci:aci-member'""").fetchone() == ("Shared", "person-1")
        assert db.execute("SELECT COUNT(*) FROM people").fetchone()[0] == 1
    records[-4]["recipient"]["contact"]["profileGivenName"] = "Changed"
    config.source.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    with pytest.raises(ValueError, match="different export snapshot"):
        import_signal(replace(config, report=config.report.with_name("third-report.json")))
    with sqlite3.connect(config.database) as db:
        assert db.execute("""SELECT current_display_name, canonical_person_id FROM platform_identities
                             WHERE source_identity_id='aci:aci-member'""").fetchone() == ("Shared", "person-1")


def test_multiple_attachments_reactions_revisions_and_unresolved_quote(tmp_path):
    config = setup(tmp_path)
    records = fixture_records()
    body = records[1]["chatItem"]["standardMessage"]
    body["attachments"].append({})
    body["reactions"].append({"authorId": "missing-recipient", "emoji": "test", "sentTimestamp": "1200"})
    body["quote"] = {"authorId": "missing-recipient", "targetSentTimestamp": "15000",
                     "text": {"body": "synthetic quote"}}
    records.insert(1, {"chatItem": {"chatId": "fixture-chat", "authorId": "2", "dateSent": "16000",
                                   "outgoing": {}, "remoteDeletedMessage": {}, "revisions": [{
                                       "dateSent": "15000", "outgoing": {},
                                       "standardMessage": {"text": {"body": "synthetic earlier text"}}}]}})
    records.insert(2, {"chatItem": {"chatId": "fixture-chat", "authorId": "1", "dateSent": "15000",
                                   "incoming": {}, "standardMessage": {"text": {"body": "synthetic later record"}}}})
    records.insert(3, {"chatItem": {"chatId": "fixture-chat", "authorId": "1", "dateSent": "17000",
                                   "incoming": {}, "standardMessage": {"quote": {"text": None}}}})
    config.source.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in records), encoding="utf-8")
    import_signal(config)
    with sqlite3.connect(config.database) as db:
        assert db.execute("SELECT COUNT(*) FROM attachments").fetchone()[0] == 4
        assert db.execute("SELECT COUNT(*) FROM attachments WHERE mime_type IS NULL").fetchone()[0] == 2
        assert db.execute("SELECT COUNT(*) FROM reactions").fetchone()[0] == 4
        deleted = db.execute("""SELECT message_type, direction, text, is_deleted, is_edited FROM messages
                                WHERE original_timestamp='16000'""").fetchone()
        assert deleted == ("deleted", "outgoing", None, 1, 1)
        assert db.execute("""SELECT r.text FROM message_revisions r JOIN messages m ON m.id=r.message_id
                             WHERE m.original_timestamp='16000'""").fetchone()[0] == "synthetic earlier text"
        quote = db.execute("""SELECT quote_author_identity_id, quote_timestamp, quote_text FROM messages
                              WHERE original_timestamp='1000' LIMIT 1""").fetchone()
        assert quote[0].endswith(":recipient:missing-recipient")
        assert quote[1:] == ("1970-01-01T00:00:15.000Z", "synthetic quote")
        assert db.execute("""SELECT quote_author_identity_id, quote_timestamp, quote_text FROM messages
                             WHERE original_timestamp='17000'""").fetchone() == (None, None, None)
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []


def test_unknown_reaction_removal_is_not_misclassified(tmp_path):
    config = setup(tmp_path)
    records = fixture_records()
    records[1]["chatItem"]["standardMessage"]["reactions"][0]["remove"] = True
    config.source.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    with pytest.raises(ValueError, match="Invalid target chat item"):
        import_signal(config)
    with sqlite3.connect(config.database) as db:
        assert db.execute("SELECT COUNT(*) FROM reactions").fetchone()[0] == 0


def test_unknown_source_record_is_counted_without_storing_its_payload(tmp_path):
    config = setup(tmp_path)
    records = fixture_records()
    records.append({"unknownType": {"secret": "PRIVATE_SECRET_MUST_NOT_BE_STORED"}})
    config.source.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    report = import_signal(config)
    assert report["source_record_types"]["other"] == 1
    with sqlite3.connect(config.database) as db:
        assert "PRIVATE_SECRET_MUST_NOT_BE_STORED" not in "\n".join(db.iterdump())


def test_private_paths_are_git_ignored_and_synthetic_fixtures_are_not():
    if not shutil.which("git"):
        pytest.skip("Git is unavailable.")
    root = Path(__file__).resolve().parents[1]
    for path in ("raw/main.jsonl", "raw/metadata.json", "processed/galastats.sqlite",
                 "processed/import-report.json", "config.toml", "tests/__pycache__/example.pyc"):
        result = subprocess.run(["git", "check-ignore", "--no-index", "-q", "--", path], cwd=root)
        assert result.returncode == 0
    for path in ("src/galastats/adapters/signal.py", "tests/test_signal_import.py",
                 "tests/fixtures/synthetic/example.jsonl"):
        result = subprocess.run(["git", "check-ignore", "--no-index", "-q", "--", path], cwd=root)
        assert result.returncode == 1


def test_authorship_alone_never_creates_a_membership_period(tmp_path):
    config = setup(tmp_path)
    records = fixture_records()
    records = [r for r in records if not (
        "chatItem" in r and any(
            name.startswith("groupMember")
            for event in r["chatItem"].get("updateMessage", {}).get("groupChange", {}).get("updates", [])
            for name in event
        )
    )]
    next(r["recipient"]["group"] for r in records
         if "recipient" in r and "group" in r["recipient"])["snapshot"]["members"] = []
    config.source.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    report = import_signal(config)
    assert report["groups"][0]["membership_periods"] == 0
    with sqlite3.connect(config.database) as db:
        assert db.execute("SELECT COUNT(*) FROM group_membership_observations WHERE evidence_type='authorship'").fetchone()[0] > 0
        assert db.execute("SELECT COUNT(*) FROM group_membership_periods").fetchone()[0] == 0
        assert db.execute("SELECT DISTINCT source_chat_id FROM messages").fetchall() == [("fixture-chat",)]


def test_cli_report_works_with_legacy_console_encoding(tmp_path):
    config = setup(tmp_path)
    records = fixture_records()
    records[-2]["recipient"]["group"]["snapshot"]["title"]["title"] = "żółć"
    config.source.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in records), encoding="utf-8")
    import_signal(config)
    env = dict(os.environ, PYTHONPATH=str(Path("src").resolve()), PYTHONIOENCODING="cp1252")
    result = subprocess.run(
        [sys.executable, "-m", "galastats.cli", "report", "--database", str(config.database)],
        capture_output=True, env=env, text=True, encoding="ascii", cwd=tmp_path,
    )
    assert result.returncode == 0
    assert json.loads(result.stdout)["groups"][0]["current_name"] == "żółć"
    history = subprocess.run(
        [sys.executable, "-m", "galastats.cli", "show-membership-history", "--database", str(config.database),
         "--chat-id", "fixture-chat"],
        capture_output=True, env=env, text=True, encoding="ascii", cwd=tmp_path,
    )
    assert history.returncode == 0
    assert set(json.loads(history.stdout)) == {"events", "observations", "periods"}


def test_manual_identity_mapping_and_unknown_event(tmp_path):
    config = setup(tmp_path)
    records = fixture_records()
    records.insert(1, {"chatItem": {"chatId": "fixture-chat", "authorId": "2", "dateSent": "900",
                                   "directionless": {}, "updateMessage": {"groupChange": {"updates": [
                                       {"unknownEventType": {"secret": "PRIVATE_SECRET_MUST_NOT_BE_STORED"}}
                                   ]}}}})
    config.source.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    config = Config(config.source, config.database, config.report, config.targets, "INFO",
                    (IdentityMapping("signal", "aci:aci-member", "person-1", "Example"),))
    result = import_signal(config)
    assert result["groups"][0]["unsupported"] == 1
    with sqlite3.connect(config.database) as db:
        assert db.execute("SELECT COUNT(*) FROM messages WHERE canonical_person_id='person-1'").fetchone()[0] == 2
        assert db.execute("SELECT COUNT(*) FROM system_event_details WHERE event_type='unsupported'").fetchone()[0] == 1


def test_simultaneous_membership_and_name_changes_do_not_invent_order(tmp_path):
    config = setup(tmp_path)
    records = fixture_records()
    records[5]["chatItem"]["dateSent"] = "2000"
    records[7]["chatItem"]["dateSent"] = "3000"
    config.source.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    import_signal(config)
    with sqlite3.connect(config.database) as db:
        periods = db.execute("""SELECT joined_at, left_at, evidence_status FROM group_membership_periods
                                 WHERE participant_platform_identity_id='signal:aci:aci-member'
                                 ORDER BY id""").fetchall()
        assert periods[0] == (None, None, "simultaneous_events")
        assert periods[1][0].endswith("05.000Z")
        assert db.execute("""SELECT COUNT(*) FROM group_name_history
                             WHERE evidence_status='name_change' AND valid_until IS NOT NULL""").fetchone()[0] == 0


def test_duplicate_recipient_is_reported_as_failed_import(tmp_path):
    config = setup(tmp_path)
    records = fixture_records()
    records.append(records[-3])
    config.source.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    with pytest.raises(ValueError, match="Duplicate recipient"):
        import_signal(config)
    with sqlite3.connect(config.database) as db:
        assert db.execute("SELECT status, errors FROM import_runs").fetchone() == ("failed", 1)


def test_snapshot_precedes_departure_and_rejoin(tmp_path):
    config = setup(tmp_path)
    records = fixture_records()
    records[0]["backupTimeMs"] = "3500"
    records[5]["chatItem"]["updateMessage"]["groupChange"]["updates"] = [
        {"groupMemberRemovedUpdate": {"removedAci": "aci-member", "removerAci": "aci-remover"}}
    ]
    config.source.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    import_signal(config)
    with sqlite3.connect(config.database) as db:
        periods = db.execute("""SELECT joined_at, left_at, status, evidence_status
                                FROM group_membership_periods
                                WHERE participant_platform_identity_id='signal:aci:aci-member'
                                ORDER BY joined_at""").fetchall()
        assert len(periods) == 2
        assert periods[0][0].endswith("02.000Z") and periods[0][1].endswith("04.000Z")
        assert periods[0][2:] == ("ended", "explicit_event_and_snapshot")
        assert periods[1][0].endswith("05.000Z") and periods[1][1] is None
        assert periods[1][2:] == ("open", "explicit_event")
        removal = db.execute("""SELECT event_type, actor_platform_identity_id, source_event_type
                                FROM group_membership_events WHERE event_type='removed'""").fetchone()
        assert removal == ("removed", "signal:aci:aci-remover", "groupMemberRemovedUpdate")


def test_reimport_restores_missing_source_children(tmp_path):
    config = setup(tmp_path)
    import_signal(config)
    with sqlite3.connect(config.database) as db:
        before = {
            table: db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            for table in ("group_name_history", "group_membership_events", "attachments", "reactions")
        }
        db.execute("DELETE FROM group_name_history WHERE evidence_status='name_change'")
        db.execute("DELETE FROM group_membership_events")
        db.execute("DELETE FROM attachments")
        db.execute("DELETE FROM reactions")
    report = import_signal(replace(config, report=config.report.with_name("second-report.json")))
    assert report["new_records_inserted"] == 0
    with sqlite3.connect(config.database) as db:
        after = {
            table: db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            for table in before
        }
    assert after == before


def test_raw_directory_is_protected_for_external_sources(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    config = Config(tmp_path / "external" / "main.jsonl", tmp_path / "processed" / "db.sqlite",
                    tmp_path / "raw" / "metadata.json", (Target("fixture-chat"),), "INFO")
    with pytest.raises(ValueError, match="source|raw"):
        check_output_paths(config)


@pytest.mark.parametrize("snapshot_time", [None, "2000"])
def test_snapshot_with_unknown_order_does_not_confirm_a_period(tmp_path, snapshot_time):
    config = setup(tmp_path)
    records = fixture_records()
    if snapshot_time is None:
        del records[0]["backupTimeMs"]
    else:
        records[0]["backupTimeMs"] = snapshot_time
    config.source.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    import_signal(config)
    with sqlite3.connect(config.database) as db:
        periods = db.execute("""SELECT status, evidence_status FROM group_membership_periods
                                 WHERE participant_platform_identity_id='signal:aci:aci-member'
                                 ORDER BY joined_at""").fetchall()
        assert periods == [("ended", "explicit_event"), ("open", "explicit_event")]
        assert db.execute("""SELECT COUNT(*) FROM group_membership_observations
                             WHERE identity_id='signal:aci:aci-member' AND evidence_type='snapshot'""").fetchone()[0] == 1
        if snapshot_time is None:
            assert db.execute("""SELECT status FROM group_membership_periods
                                 WHERE participant_platform_identity_id='signal:aci:unresolved-self-like'""").fetchone()[0] == "snapshot_observed"


def test_duplicate_source_events_are_preserved_without_inventing_order(tmp_path):
    config = setup(tmp_path)
    records = fixture_records()
    records.insert(4, records[3])
    config.source.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    first = import_signal(config)
    second = import_signal(replace(config, report=config.report.with_name("second-report.json")))
    assert first["duplicate_source_records"] == 2
    assert second["new_records_inserted"] == 0
    with sqlite3.connect(config.database) as db:
        assert db.execute("""SELECT COUNT(*) FROM group_membership_events
                             WHERE event_type='joined'""").fetchone()[0] == 3
        assert db.execute("""SELECT COUNT(*) FROM group_membership_periods
                             WHERE evidence_status='simultaneous_events'
                             AND joined_at IS NULL AND left_at IS NULL""").fetchone()[0] == 1


def test_ambiguous_group_update_fails_without_losing_an_event(tmp_path):
    config = setup(tmp_path)
    records = fixture_records()
    update = records[3]["chatItem"]["updateMessage"]["groupChange"]["updates"][0]
    update["groupMemberLeftUpdate"] = {"aci": "aci-member"}
    config.source.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    with pytest.raises(ValueError, match="Invalid target chat item"):
        import_signal(config)
    with sqlite3.connect(config.database) as db:
        assert db.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 0
        assert db.execute("SELECT status FROM import_runs").fetchone()[0] == "failed"


def test_group_name_update_without_name_is_reported_as_unsupported(tmp_path):
    config = setup(tmp_path)
    records = fixture_records()
    records[4]["chatItem"]["updateMessage"]["groupChange"]["updates"] = [{"groupNameUpdate": {}}]
    config.source.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    report = import_signal(config)
    assert report["groups"][0]["unsupported"] == 1
    assert report["groups"][0]["name_changes"] == 1
