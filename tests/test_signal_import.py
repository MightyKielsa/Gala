import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

from galastats.config import Config, IdentityMapping, Target, check_output_paths, load_config
from galastats.cli import main
from galastats.importer import import_signal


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
    second = import_signal(config)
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
        import_signal(config)
    with sqlite3.connect(config.database) as db:
        assert db.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 9
    bad = Config(config.source, config.source.parent / "data.sqlite", config.report, config.targets, "INFO")
    with pytest.raises(ValueError, match="source directory"):
        check_output_paths(bad)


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
    report = import_signal(config)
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
    second = import_signal(config)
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
