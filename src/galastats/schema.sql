CREATE TABLE people (
    id TEXT PRIMARY KEY, display_name TEXT NOT NULL, notes TEXT
);
CREATE TABLE platform_identities (
    id TEXT PRIMARY KEY, source_platform TEXT NOT NULL, source_identity_id TEXT NOT NULL,
    current_display_name TEXT, canonical_person_id TEXT REFERENCES people(id),
    UNIQUE(source_platform, source_identity_id)
);
CREATE TABLE groups (
    id TEXT PRIMARY KEY, source_platform TEXT NOT NULL, source_chat_id TEXT NOT NULL,
    current_name TEXT, created_at TEXT,
    UNIQUE(source_platform, source_chat_id)
);
CREATE TABLE import_runs (
    id TEXT PRIMARY KEY, source_platform TEXT NOT NULL, snapshot_id TEXT NOT NULL,
    started_at TEXT NOT NULL, completed_at TEXT, input_file TEXT NOT NULL,
    target_group_ids TEXT NOT NULL, records_processed INTEGER NOT NULL DEFAULT 0,
    records_imported INTEGER NOT NULL DEFAULT 0, errors INTEGER NOT NULL DEFAULT 0,
    warnings INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL, report_json TEXT
);
CREATE INDEX import_runs_snapshot ON import_runs(snapshot_id, status);
CREATE TABLE messages (
    id TEXT PRIMARY KEY, group_id TEXT NOT NULL REFERENCES groups(id),
    source_platform TEXT NOT NULL, source_chat_id TEXT NOT NULL,
    source_message_id TEXT, source_record_identifier TEXT NOT NULL,
    sender_platform_identity_id TEXT NOT NULL REFERENCES platform_identities(id),
    canonical_person_id TEXT REFERENCES people(id), timestamp_utc TEXT NOT NULL,
    original_timestamp TEXT NOT NULL, text TEXT, message_type TEXT NOT NULL,
    direction TEXT, is_edited INTEGER NOT NULL, is_deleted INTEGER NOT NULL,
    quote_author_identity_id TEXT REFERENCES platform_identities(id),
    quote_timestamp TEXT, quote_text TEXT, quote_type TEXT, event_type TEXT,
    poll_question TEXT, poll_multiple INTEGER, import_run_id TEXT NOT NULL REFERENCES import_runs(id),
    unsupported INTEGER NOT NULL DEFAULT 0,
    UNIQUE(source_platform, source_record_identifier)
);
CREATE INDEX messages_chat_time ON messages(source_chat_id, timestamp_utc);
CREATE INDEX messages_sender ON messages(sender_platform_identity_id);
CREATE INDEX messages_source_id ON messages(source_platform, source_message_id);
CREATE TABLE message_revisions (
    message_id TEXT NOT NULL REFERENCES messages(id), ordinal INTEGER NOT NULL,
    timestamp_utc TEXT NOT NULL, original_timestamp TEXT NOT NULL, text TEXT, direction TEXT,
    PRIMARY KEY(message_id, ordinal)
);
CREATE TABLE system_event_details (
    message_id TEXT NOT NULL REFERENCES messages(id), ordinal INTEGER NOT NULL, event_type TEXT NOT NULL,
    PRIMARY KEY(message_id, ordinal)
);
CREATE TABLE system_event_metadata (
    message_id TEXT PRIMARY KEY REFERENCES messages(id), details_json TEXT NOT NULL
);
CREATE TABLE sticker_metadata (
    message_id TEXT PRIMARY KEY REFERENCES messages(id), pack_id TEXT, sticker_id INTEGER, emoji TEXT
);
CREATE TABLE attachments (
    message_id TEXT NOT NULL REFERENCES messages(id), ordinal INTEGER NOT NULL,
    source_attachment_id TEXT, attachment_type TEXT, filename TEXT, mime_type TEXT, size INTEGER,
    PRIMARY KEY(message_id, ordinal)
);
CREATE TABLE revision_attachments (
    message_id TEXT NOT NULL, revision_ordinal INTEGER NOT NULL, ordinal INTEGER NOT NULL,
    source_attachment_id TEXT, attachment_type TEXT, filename TEXT, mime_type TEXT, size INTEGER,
    PRIMARY KEY(message_id, revision_ordinal, ordinal),
    FOREIGN KEY(message_id, revision_ordinal) REFERENCES message_revisions(message_id, ordinal)
);
CREATE TABLE link_previews (
    message_id TEXT NOT NULL REFERENCES messages(id), ordinal INTEGER NOT NULL,
    url TEXT, title TEXT, description TEXT, PRIMARY KEY(message_id, ordinal)
);
CREATE TABLE reactions (
    message_id TEXT NOT NULL REFERENCES messages(id), ordinal INTEGER NOT NULL,
    identity_id TEXT NOT NULL REFERENCES platform_identities(id), value TEXT NOT NULL,
    timestamp_utc TEXT, source_sort_order TEXT, PRIMARY KEY(message_id, ordinal)
);
CREATE TABLE poll_options (
    message_id TEXT NOT NULL REFERENCES messages(id), ordinal INTEGER NOT NULL,
    option_text TEXT NOT NULL, PRIMARY KEY(message_id, ordinal)
);
CREATE TABLE poll_votes (
    message_id TEXT NOT NULL, option_ordinal INTEGER NOT NULL, ordinal INTEGER NOT NULL,
    identity_id TEXT NOT NULL REFERENCES platform_identities(id), vote_count INTEGER NOT NULL,
    PRIMARY KEY(message_id, option_ordinal, ordinal),
    FOREIGN KEY(message_id, option_ordinal) REFERENCES poll_options(message_id, ordinal)
);
CREATE TABLE group_name_history (
    id TEXT PRIMARY KEY, group_id TEXT NOT NULL REFERENCES groups(id), group_name TEXT NOT NULL,
    valid_from TEXT, valid_until TEXT, source_event_id TEXT REFERENCES messages(id),
    evidence_status TEXT NOT NULL
);
CREATE TABLE group_membership_events (
    id TEXT PRIMARY KEY, group_id TEXT NOT NULL REFERENCES groups(id),
    participant_platform_identity_id TEXT REFERENCES platform_identities(id), event_type TEXT NOT NULL,
    event_timestamp TEXT NOT NULL, actor_platform_identity_id TEXT REFERENCES platform_identities(id),
    source_event_id TEXT NOT NULL REFERENCES messages(id), source_event_type TEXT NOT NULL
);
CREATE TABLE group_membership_observations (
    group_id TEXT NOT NULL REFERENCES groups(id), identity_id TEXT NOT NULL REFERENCES platform_identities(id),
    evidence_type TEXT NOT NULL, observed_at TEXT, PRIMARY KEY(group_id, identity_id, evidence_type)
);
CREATE TABLE group_membership_periods (
    id TEXT PRIMARY KEY, group_id TEXT NOT NULL REFERENCES groups(id),
    participant_platform_identity_id TEXT NOT NULL REFERENCES platform_identities(id),
    joined_at TEXT, left_at TEXT, status TEXT NOT NULL, evidence_status TEXT NOT NULL
);
PRAGMA user_version = 3;
