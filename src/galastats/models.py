"""Source-independent records exchanged between adapters and storage."""

from dataclasses import dataclass, field


@dataclass(frozen=True)
class Identity:
    id: str
    source: str
    source_id: str
    display_name: str | None = None


@dataclass(frozen=True)
class Group:
    id: str
    source: str
    source_chat_id: str
    current_name: str | None
    snapshot_members: tuple[str, ...] = ()


@dataclass(frozen=True)
class Attachment:
    source_id: str | None
    kind: str | None
    filename: str | None
    mime_type: str | None
    size: int | None


@dataclass(frozen=True)
class Reaction:
    identity_id: str
    value: str
    timestamp: str | None
    source_sort_order: str | None = None


@dataclass(frozen=True)
class MembershipEvent:
    id: str
    participant_id: str | None
    actor_id: str | None
    kind: str
    source_type: str
    timestamp: str


@dataclass(frozen=True)
class NameEvent:
    id: str
    name: str
    timestamp: str


@dataclass(frozen=True)
class Revision:
    timestamp: str
    original_timestamp: str
    text: str | None
    direction: str | None
    attachments: tuple[Attachment, ...] = ()


@dataclass
class Message:
    id: str
    group_id: str
    source: str
    source_chat_id: str
    source_record_identifier: str
    sender_id: str
    timestamp: str
    original_timestamp: str
    kind: str
    direction: str | None
    text: str | None = None
    source_message_id: str | None = None
    edited: bool = False
    deleted: bool = False
    quote_author_id: str | None = None
    quote_timestamp: str | None = None
    quote_text: str | None = None
    quote_type: str | None = None
    attachments: list[Attachment] = field(default_factory=list)
    reactions: list[Reaction] = field(default_factory=list)
    revisions: list[Revision] = field(default_factory=list)
    link_previews: list[tuple[str | None, str | None, str | None]] = field(default_factory=list)
    membership_events: list[MembershipEvent] = field(default_factory=list)
    name_events: list[NameEvent] = field(default_factory=list)
    system_event_types: list[str] = field(default_factory=list)
    event_metadata: dict[str, object] | None = None
    event_identity_ids: set[str] = field(default_factory=set)
    sticker_pack_id: str | None = None
    sticker_id: int | None = None
    sticker_emoji: str | None = None
    poll_question: str | None = None
    poll_multiple: bool | None = None
    poll_options: list[tuple[str, list[tuple[str, int]]]] = field(default_factory=list)
    event_type: str | None = None
    unsupported: bool = False
