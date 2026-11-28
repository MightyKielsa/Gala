"""Streaming Signal Desktop JSONL adapter.

Only explicitly selected fields are translated; source objects are never stored.
"""

from collections import Counter
from collections.abc import Iterator
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path

from galastats.adapters.base import SourceAdapter
from galastats.config import Target
from galastats.models import (
    Attachment, Group, Identity, MembershipEvent, Message, NameEvent, Reaction, Revision,
)


def utc(milliseconds: str | int) -> str:
    if isinstance(milliseconds, bool) or not isinstance(milliseconds, (str, int)):
        raise ValueError("Timestamp must be an integer or integer string.")
    value = int(milliseconds)
    seconds, remainder = divmod(value, 1000)
    return datetime.fromtimestamp(seconds, timezone.utc).replace(
        microsecond=remainder * 1000
    ).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def name_of(contact: dict) -> str | None:
    nickname = contact.get("nickname")
    if nickname is None:
        nickname = {}
    if not isinstance(nickname, dict):
        raise ValueError("Invalid contact nickname metadata.")
    for given, family in (
        (nickname.get("given"), nickname.get("family")),
        (contact.get("systemGivenName"), contact.get("systemFamilyName")),
        (contact.get("profileGivenName"), contact.get("profileFamilyName")),
    ):
        name = " ".join(part for part in (given, family) if part)
        if name:
            return name
    return None


def direction(item: dict) -> str | None:
    fields = [key for key in ("incoming", "outgoing", "directionless") if key in item]
    if len(fields) != 1:
        raise ValueError("A chat item must have exactly one direction.")
    if not isinstance(item[fields[0]], dict):
        raise ValueError("Chat item direction metadata must be an object.")
    return fields[0]


def attachment(data: dict) -> Attachment:
    if not isinstance(data, dict):
        raise ValueError("Attachment metadata must be an object.")
    pointer = data.get("pointer", data)
    if not isinstance(pointer, dict):
        raise ValueError("Attachment pointer must be an object.")
    locator = pointer.get("locatorInfo", {})
    if not isinstance(locator, dict):
        raise ValueError("Attachment locator must be an object.")
    return Attachment(
        source_id=data.get("clientUuid"),
        kind=data.get("flag"),
        filename=pointer.get("fileName"),
        mime_type=pointer.get("contentType"),
        size=locator.get("size"),
    )


def message_text(data: dict) -> str | None:
    if not isinstance(data, dict):
        raise ValueError("Message text container must be an object.")
    text = data.get("text")
    if text is None:
        return None
    if not isinstance(text, dict):
        raise ValueError("Message text must be an object.")
    value = text.get("body")
    if value is not None and not isinstance(value, str):
        raise ValueError("Message text body must be a string.")
    return value


class SignalAdapter(SourceAdapter):
    def __init__(self, path: Path, targets: tuple[Target, ...]):
        self.path = path
        self.targets = targets
        self.snapshot = ""
        self.source_counts: Counter[str] = Counter()
        self.total_records = 0
        self.target_counts: Counter[str] = Counter()
        self.recipients: dict[str, dict] = {}
        self.chats: dict[str, dict] = {}
        self.identities: dict[str, Identity] = {}
        self.recipient_identities: dict[str, str] = {}
        self.service_identities: dict[str, str] = {}
        self.groups: dict[str, Group] = {}
        self.snapshot_time: str | None = None
        self.self_identity: str | None = None
        self.account_name: str | None = None
        self.duplicate_records = 0
        self.missing_recipients: set[str] = set()
        self.unmatched_service_ids: set[str] = set()

    def _records(self, digest: object) -> Iterator[tuple[int, dict]]:
        with self.path.open("rb") as stream:
            for line_number, line in enumerate(stream, 1):
                digest.update(line)
                try:
                    value = json.loads(line.decode("utf-8-sig"))
                except (UnicodeDecodeError, json.JSONDecodeError) as error:
                    raise ValueError(f"Invalid JSON at source line {line_number}.") from error
                if not isinstance(value, dict):
                    raise ValueError(f"Non-object at source line {line_number}.")
                yield line_number, value

    def scan(self) -> None:
        digest = hashlib.sha256()
        for line_number, record in self._records(digest):
            self.total_records += 1
            if "chatItem" in record:
                self.source_counts["chatItem"] += 1
                item = record["chatItem"]
                if not isinstance(item, dict):
                    raise ValueError(f"Invalid chat item at source line {line_number}.")
                value = item.get("chatId")
                if isinstance(value, bool) or not isinstance(value, (str, int)) or value == "":
                    raise ValueError(f"Invalid chat item chat ID at source line {line_number}.")
                chat_id = str(value)
                self.target_counts[chat_id] += int(chat_id in {t.chat_id for t in self.targets})
            elif "recipient" in record:
                self.source_counts["recipient"] += 1
                item = record["recipient"]
                if not isinstance(item, dict) or isinstance(item.get("id"), bool) or not isinstance(item.get("id"), (str, int)) or item.get("id") == "":
                    raise ValueError(f"Invalid recipient at source line {line_number}.")
                recipient_id = str(item["id"])
                if recipient_id in self.recipients:
                    raise ValueError("Duplicate recipient ID in source.")
                self.recipients[recipient_id] = item
            elif "chat" in record:
                self.source_counts["chat"] += 1
                item = record["chat"]
                if not isinstance(item, dict) or isinstance(item.get("id"), bool) or not isinstance(item.get("id"), (str, int)) or item.get("id") == "":
                    raise ValueError(f"Invalid chat at source line {line_number}.")
                chat_id = str(item["id"])
                if chat_id in self.chats:
                    raise ValueError("Duplicate chat ID in source.")
                self.chats[chat_id] = item
            else:
                key = next((k for k in ("account", "installedStickerPack", "chatFolder", "version") if k in record), "other")
                self.source_counts[key] += 1
                if key == "account":
                    account = record["account"]
                    if not isinstance(account, dict):
                        raise ValueError(f"Invalid account at source line {line_number}.")
                    self.account_name = name_of({
                        "profileGivenName": account.get("givenName"),
                        "profileFamilyName": account.get("familyName"),
                    })
            if "backupTimeMs" in record:
                try:
                    self.snapshot_time = utc(record["backupTimeMs"])
                except (ValueError, TypeError, OverflowError, OSError) as error:
                    raise ValueError(f"Invalid backup timestamp at source line {line_number}.") from error
        self.snapshot = digest.hexdigest()
        for recipient_id, record in self.recipients.items():
            contact = record.get("contact", {})
            if contact is None:
                contact = {}
            if not isinstance(contact, dict):
                raise ValueError("Invalid contact metadata.")
            if "self" not in record and "contact" not in record:
                continue
            aci = contact.get("aci")
            if aci is not None and (not isinstance(aci, str) or not aci):
                raise ValueError("Invalid contact service identity.")
            source_id = f"aci:{aci}" if aci else f"snapshot:{self.snapshot}:recipient:{recipient_id}"
            identity_id = f"signal:{source_id}"
            identity = Identity(identity_id, "signal", source_id,
                                self.account_name if "self" in record else name_of(contact))
            self.identities[identity_id] = identity
            self.recipient_identities[recipient_id] = identity_id
            if aci:
                self.service_identities[aci] = identity_id
            if "self" in record:
                self.self_identity = identity_id
        for target in self.targets:
            chat = self.chats.get(target.chat_id)
            if not chat:
                raise ValueError(f"Target chat {target.chat_id} was not found.")
            recipient = self.recipients.get(str(chat.get("recipientId")))
            if not recipient or "group" not in recipient:
                raise ValueError(f"Target chat {target.chat_id} is not a group.")
            group = recipient["group"]
            if not isinstance(group, dict) or not isinstance(group.get("snapshot", {}), dict):
                raise ValueError("Invalid group snapshot metadata.")
            snapshot = group.get("snapshot", {})
            source_members = snapshot.get("members", [])
            if not isinstance(source_members, list) or any(
                not isinstance(member, dict) or "userId" not in member for member in source_members
            ):
                raise ValueError("Invalid group snapshot members.")
            members = tuple(self.service_identity(member["userId"]) for member in source_members)
            title = snapshot.get("title")
            if title is None:
                title = {}
            if not isinstance(title, dict) or (title.get("title") is not None and not isinstance(title["title"], str)):
                raise ValueError("Invalid group snapshot title.")
            self.groups[target.chat_id] = Group(
                f"signal:chat:{target.chat_id}", "signal", target.chat_id,
                title.get("title"), members,
            )

    def service_identity(self, service_id: str) -> str:
        if not isinstance(service_id, str) or not service_id:
            raise ValueError("Invalid group service identity.")
        if service_id not in self.service_identities:
            self.unmatched_service_ids.add(service_id)
            source_id = f"aci:{service_id}"
            identity_id = f"signal:{source_id}"
            self.identities[identity_id] = Identity(identity_id, "signal", source_id)
            self.service_identities[service_id] = identity_id
        return self.service_identities[service_id]

    def recipient_identity(self, recipient_id: str) -> str:
        if isinstance(recipient_id, bool) or not isinstance(recipient_id, (str, int)) or recipient_id == "":
            raise ValueError("Invalid recipient identity.")
        recipient_id = str(recipient_id)
        if recipient_id not in self.recipient_identities:
            self.missing_recipients.add(recipient_id)
            source_id = f"snapshot:{self.snapshot}:recipient:{recipient_id}"
            identity_id = f"signal:{source_id}"
            self.identities[identity_id] = Identity(identity_id, "signal", source_id)
            self.recipient_identities[recipient_id] = identity_id
        return self.recipient_identities[recipient_id]

    def messages(self) -> Iterator[Message]:
        digest = hashlib.sha256()
        seen: set[bytes] = set()
        for line_number, record in self._records(digest):
            item = record.get("chatItem")
            if item is None or str(item.get("chatId", "")) not in self.groups:
                continue
            fingerprint = hashlib.sha256(json.dumps(item, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()).digest()
            if fingerprint in seen:
                self.duplicate_records += 1
            seen.add(fingerprint)
            try:
                yield self._message(item, line_number)
            except (KeyError, TypeError, ValueError, OverflowError, OSError) as error:
                raise ValueError(f"Invalid target chat item at source line {line_number}.") from error
        if digest.hexdigest() != self.snapshot:
            raise ValueError("Source changed between metadata and message passes.")

    def _message(self, item: dict, line: int) -> Message:
        chat_id = str(item["chatId"])
        record_id = f"{self.snapshot}:{line}"
        message_id = f"signal:{record_id}"
        timestamp = utc(item["dateSent"])
        payloads = [key for key in ("standardMessage", "updateMessage", "remoteDeletedMessage", "stickerMessage", "poll") if key in item]
        if len(payloads) > 1:
            raise ValueError("Chat item has conflicting message payloads.")
        payload = payloads[0] if payloads else "unsupported"
        kind = {
            "standardMessage": "standard", "updateMessage": "system",
            "remoteDeletedMessage": "deleted", "stickerMessage": "sticker",
            "poll": "poll", "unsupported": "unsupported",
        }[payload]
        message = Message(
            id=message_id, group_id=self.groups[chat_id].id, source="signal",
            source_chat_id=chat_id, source_record_identifier=record_id,
            sender_id=self.recipient_identity(item["authorId"]), timestamp=timestamp,
            original_timestamp=str(item["dateSent"]), kind=kind, direction=direction(item),
            edited=bool(item.get("revisions")), deleted=payload == "remoteDeletedMessage",
            unsupported=payload == "unsupported",
        )
        body = item.get(payload, {})
        if not isinstance(body, dict):
            raise ValueError("Message payload must be an object.")
        if payload == "standardMessage":
            message.text = message_text(body)
            message.attachments = [attachment(a) for a in body.get("attachments", [])]
            previews = body.get("linkPreview", [])
            if not isinstance(previews, list):
                raise ValueError("Link previews must be a list.")
            for preview in previews:
                if not isinstance(preview, dict) or any(
                    preview.get(key) is not None and not isinstance(preview[key], str)
                    for key in ("title", "description")
                ):
                    raise ValueError("Invalid link preview metadata.")
                message.link_previews.append((None, preview.get("title"), preview.get("description")))
            quote = body.get("quote")
            if quote is not None:
                if not isinstance(quote, dict):
                    raise ValueError("Quote must be an object.")
                if quote.get("authorId") is not None:
                    message.quote_author_id = self.recipient_identity(quote["authorId"])
                if quote.get("targetSentTimestamp") is not None:
                    message.quote_timestamp = utc(quote["targetSentTimestamp"])
                message.quote_text = message_text(quote)
                message.quote_type = quote.get("type")
        elif payload == "stickerMessage":
            sticker = body.get("sticker", {})
            if not isinstance(sticker, dict):
                raise ValueError("Sticker metadata must be an object.")
            message.sticker_pack_id = sticker.get("packId")
            message.sticker_id = sticker.get("stickerId")
            message.sticker_emoji = sticker.get("emoji")
            if (message.sticker_pack_id is not None and not isinstance(message.sticker_pack_id, str)
                    or message.sticker_emoji is not None and not isinstance(message.sticker_emoji, str)
                    or message.sticker_id is not None and (
                        isinstance(message.sticker_id, bool) or not isinstance(message.sticker_id, int))):
                raise ValueError("Invalid sticker metadata.")
            if "data" in sticker:
                message.attachments.append(attachment(sticker["data"]))
        elif payload == "poll":
            message.poll_question = body.get("question")
            message.poll_multiple = body.get("allowMultiple")
            for option in body.get("options", []):
                message.poll_options.append((
                    option["option"],
                    [(self.recipient_identity(v["voterId"]), v["voteCount"]) for v in option.get("votes", [])],
                ))
        elif payload == "updateMessage":
            self._events(message, body)
        reactions = body.get("reactions", [])
        if not isinstance(reactions, list):
            raise ValueError("Reactions must be a list.")
        for reaction in reactions:
            if not isinstance(reaction, dict) or set(reaction) - {"authorId", "emoji", "sentTimestamp", "sortOrder"}:
                raise ValueError("Unsupported reaction metadata.")
            if not isinstance(reaction.get("emoji"), str):
                raise ValueError("Invalid reaction value.")
            order = reaction.get("sortOrder")
            if order is not None and (isinstance(order, bool) or not isinstance(order, (str, int))):
                raise ValueError("Invalid reaction sort order.")
            message.reactions.append(Reaction(
                self.recipient_identity(reaction["authorId"]), reaction["emoji"],
                utc(reaction["sentTimestamp"]) if reaction.get("sentTimestamp") is not None else None,
                str(order) if order is not None else None,
            ))
        message.revisions = [
            Revision(utc(r["dateSent"]), str(r["dateSent"]),
                     message_text(r.get("standardMessage", {})), direction(r),
                     tuple(attachment(a) for a in r.get("standardMessage", {}).get("attachments", [])))
            for r in item.get("revisions", [])
        ]
        return message

    def _events(self, message: Message, update: dict) -> None:
        recognized = ("groupChange", "groupCall", "individualCall", "pinMessage", "profileChange", "simpleUpdate")
        message.event_type = next((key for key in recognized if key in update), "unsupported")
        message.unsupported = message.event_type == "unsupported"
        if len(update) != 1:
            message.unsupported = True
        if message.event_type in ("groupCall", "pinMessage", "simpleUpdate"):
            details = update[message.event_type]
            if not isinstance(details, dict):
                raise ValueError("A system event must be an object.")
            metadata: dict[str, object] = {}
            direct_fields = {
                "groupCall": {"callId": "call_id", "state": "state", "read": "read"},
                "pinMessage": {},
                "simpleUpdate": {"type": "type"},
            }[message.event_type]
            timestamps = {
                "groupCall": {"startedCallTimestamp": "started_at", "endedCallTimestamp": "ended_at"},
                "pinMessage": {"targetSentTimestamp": "target_timestamp"},
                "simpleUpdate": {},
            }[message.event_type]
            identities = {
                "groupCall": {"startedCallRecipientId": "started_by_identity_id",
                              "ringerRecipientId": "ringer_identity_id"},
                "pinMessage": {"authorId": "target_author_identity_id"},
                "simpleUpdate": {},
            }[message.event_type]
            for source, target in direct_fields.items():
                if source in details:
                    value = details[source]
                    expected = bool if source == "read" else str
                    if value is not None and not isinstance(value, expected):
                        raise ValueError("Invalid system event metadata.")
                    metadata[target] = value
            for source, target in timestamps.items():
                if source in details:
                    value = details[source]
                    if value is not None and (isinstance(value, bool) or not isinstance(value, (str, int))):
                        raise ValueError("Invalid system event timestamp.")
                    metadata[target + "_original"] = str(value) if value is not None else None
                    metadata[target + "_utc"] = utc(value) if value is not None else None
            for source, target in identities.items():
                if source in details:
                    value = details[source]
                    if value is not None and (isinstance(value, bool) or not isinstance(value, (str, int)) or value == ""):
                        raise ValueError("Invalid system event recipient.")
                    identity = self.recipient_identity(value) if value is not None else None
                    metadata[target] = identity
                    if identity:
                        message.event_identity_ids.add(identity)
            if set(details) - (set(direct_fields) | set(timestamps) | set(identities)):
                message.unsupported = True
            message.event_metadata = metadata
        elif message.event_type in ("individualCall", "profileChange"):
            message.unsupported = True
        membership = {
            "groupMemberJoinedUpdate": ("joined", "newMemberAci", None),
            "groupMemberAddedUpdate": ("added", "newMemberAci", "updaterAci"),
            "groupMemberLeftUpdate": ("left", "aci", None),
            "groupMemberRemovedUpdate": ("removed", "removedAci", "removerAci"),
            "groupInvitationAcceptedUpdate": ("joined", "newMemberAci", None),
            "selfInvitedOtherUserToGroupUpdate": ("invited", "inviteeServiceId", None),
            "selfInvitedToGroupUpdate": ("invited", None, "inviterAci"),
            "groupUnknownInviteeUpdate": ("invited", None, "inviterAci"),
        }
        known_events = set(membership) | {
            "groupNameUpdate", "groupAdminStatusUpdate", "groupAvatarUpdate",
            "groupCreationUpdate", "groupDescriptionUpdate",
        }
        allowed_fields = {
            "groupMemberJoinedUpdate": {"newMemberAci"},
            "groupMemberAddedUpdate": {"newMemberAci", "updaterAci"},
            "groupMemberLeftUpdate": {"aci"},
            "groupMemberRemovedUpdate": {"removedAci", "removerAci"},
            "groupInvitationAcceptedUpdate": {"newMemberAci"},
            "selfInvitedOtherUserToGroupUpdate": {"inviteeServiceId"},
            "selfInvitedToGroupUpdate": {"inviterAci"},
            "groupUnknownInviteeUpdate": {"inviterAci"},
            "groupNameUpdate": {"newGroupName", "updaterAci"},
            "groupAvatarUpdate": {"updaterAci"},
            "groupDescriptionUpdate": {"newDescription", "updaterAci"},
            "groupAdminStatusUpdate": set(),
            "groupCreationUpdate": set(),
        }
        group_updates: list[dict[str, object]] = []
        group_change = update.get("groupChange", {})
        if not isinstance(group_change, dict) or not isinstance(group_change.get("updates", []), list):
            raise ValueError("A group change must contain an updates list.")
        if set(group_change) - {"updates"}:
            message.unsupported = True
        for index, event in enumerate(group_change.get("updates", [])):
            if not isinstance(event, dict) or len(event) != 1:
                raise ValueError("A group change update must contain exactly one event.")
            for event_type, details in event.items():
                if event_type in known_events and not isinstance(details, dict):
                    raise ValueError("A known group change event must be an object.")
                message.system_event_types.append(event_type if event_type in known_events else "unsupported")
                if event_type not in known_events:
                    message.unsupported = True
                metadata: dict[str, object] = {"type": event_type if event_type in known_events else "unsupported"}
                if event_type in known_events and set(details) - allowed_fields[event_type]:
                    message.unsupported = True
                if event_type in known_events and "updaterAci" in details:
                    updater = details["updaterAci"]
                    if updater is not None and (not isinstance(updater, str) or not updater):
                        raise ValueError("Invalid system event service identity.")
                    identity_id = self.service_identity(updater) if updater is not None else None
                    metadata["updater_identity_id"] = identity_id
                    if identity_id:
                        message.event_identity_ids.add(identity_id)
                if event_type == "groupDescriptionUpdate" and "newDescription" in details:
                    description = details["newDescription"]
                    if description is not None and not isinstance(description, str):
                        raise ValueError("Invalid group description.")
                    metadata["new_description"] = description
                if event_type == "groupNameUpdate" and "newGroupName" in details:
                    name = details["newGroupName"]
                    if name is not None and not isinstance(name, str):
                        raise ValueError("Invalid group name.")
                    metadata["new_name"] = name
                group_updates.append(metadata)
                event_id = f"{message.id}:event:{index}"
                if event_type == "groupNameUpdate":
                    if isinstance(details, dict) and isinstance(details.get("newGroupName"), str):
                        message.name_events.append(NameEvent(event_id, details["newGroupName"], message.timestamp))
                    else:
                        message.unsupported = True
                if event_type in membership:
                    kind, participant_key, actor_key = membership[event_type]
                    participant = details.get(participant_key) if participant_key else None
                    actor = details.get(actor_key) if actor_key else None
                    participant_id = self.service_identity(participant) if participant else None
                    if event_type == "selfInvitedToGroupUpdate":
                        participant_id = self.self_identity
                    actor_id = self.service_identity(actor) if actor else None
                    if event_type == "selfInvitedOtherUserToGroupUpdate":
                        actor_id = self.self_identity
                    message.membership_events.append(MembershipEvent(
                        event_id, participant_id, actor_id, kind, event_type, message.timestamp,
                    ))
        if message.event_type == "groupChange":
            message.event_metadata = {"updates": group_updates}
