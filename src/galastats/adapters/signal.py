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
    value = int(milliseconds)
    seconds, remainder = divmod(value, 1000)
    return datetime.fromtimestamp(seconds, timezone.utc).replace(
        microsecond=remainder * 1000
    ).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def name_of(contact: dict) -> str | None:
    nickname = contact.get("nickname", {})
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
    return fields[0]


def attachment(data: dict) -> Attachment:
    pointer = data.get("pointer", data)
    locator = pointer.get("locatorInfo", {})
    return Attachment(
        source_id=data.get("clientUuid"),
        kind=data.get("flag"),
        filename=pointer.get("fileName"),
        mime_type=pointer.get("contentType"),
        size=locator.get("size"),
    )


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
        for _, record in self._records(digest):
            self.total_records += 1
            if "chatItem" in record:
                self.source_counts["chatItem"] += 1
                chat_id = str(record["chatItem"].get("chatId", ""))
                self.target_counts[chat_id] += int(chat_id in {t.chat_id for t in self.targets})
            elif "recipient" in record:
                self.source_counts["recipient"] += 1
                item = record["recipient"]
                recipient_id = str(item["id"])
                if recipient_id in self.recipients:
                    raise ValueError("Duplicate recipient ID in source.")
                self.recipients[recipient_id] = item
            elif "chat" in record:
                self.source_counts["chat"] += 1
                item = record["chat"]
                chat_id = str(item["id"])
                if chat_id in self.chats:
                    raise ValueError("Duplicate chat ID in source.")
                self.chats[chat_id] = item
            else:
                key = next((k for k in ("account", "installedStickerPack", "chatFolder", "version") if k in record), "other")
                self.source_counts[key] += 1
                if key == "account":
                    account = record["account"]
                    self.account_name = name_of({
                        "profileGivenName": account.get("givenName"),
                        "profileFamilyName": account.get("familyName"),
                    })
            if "backupTimeMs" in record:
                self.snapshot_time = utc(record["backupTimeMs"])
        self.snapshot = digest.hexdigest()
        for recipient_id, record in self.recipients.items():
            contact = record.get("contact", {})
            if "self" not in record and "contact" not in record:
                continue
            aci = contact.get("aci")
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
            snapshot = recipient["group"].get("snapshot", {})
            members = tuple(self.service_identity(member["userId"]) for member in snapshot.get("members", []))
            self.groups[target.chat_id] = Group(
                f"signal:chat:{target.chat_id}", "signal", target.chat_id,
                snapshot.get("title", {}).get("title"), members,
            )

    def service_identity(self, service_id: str) -> str:
        if service_id not in self.service_identities:
            self.unmatched_service_ids.add(service_id)
            source_id = f"aci:{service_id}"
            identity_id = f"signal:{source_id}"
            self.identities[identity_id] = Identity(identity_id, "signal", source_id)
            self.service_identities[service_id] = identity_id
        return self.service_identities[service_id]

    def recipient_identity(self, recipient_id: str) -> str:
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
            except (KeyError, TypeError, ValueError, OverflowError) as error:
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
        if payload == "standardMessage":
            message.text = body.get("text", {}).get("body")
            message.attachments = [attachment(a) for a in body.get("attachments", [])]
            message.link_previews = [
                (None, preview.get("title"), preview.get("description"))
                for preview in body.get("linkPreview", [])
            ]
            quote = body.get("quote")
            if quote is not None:
                message.quote_author_id = self.recipient_identity(quote["authorId"])
                message.quote_timestamp = utc(quote["targetSentTimestamp"]) if "targetSentTimestamp" in quote else None
                message.quote_text = quote.get("text", {}).get("body")
                message.quote_type = quote.get("type")
        elif payload == "stickerMessage":
            sticker = body.get("sticker", {})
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
        message.reactions = [
            Reaction(self.recipient_identity(r["authorId"]), r["emoji"],
                     utc(r["sentTimestamp"]) if "sentTimestamp" in r else None)
            for r in body.get("reactions", [])
        ]
        message.revisions = [
            Revision(utc(r["dateSent"]), str(r["dateSent"]),
                     r.get("standardMessage", {}).get("text", {}).get("body"), direction(r),
                     tuple(attachment(a) for a in r.get("standardMessage", {}).get("attachments", [])))
            for r in item.get("revisions", [])
        ]
        return message

    def _events(self, message: Message, update: dict) -> None:
        recognized = ("groupChange", "groupCall", "individualCall", "pinMessage", "profileChange", "simpleUpdate")
        message.event_type = next((key for key in recognized if key in update), "unsupported")
        message.unsupported = message.event_type == "unsupported"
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
        for index, event in enumerate(update.get("groupChange", {}).get("updates", [])):
            if not isinstance(event, dict) or len(event) != 1:
                raise ValueError("A group change update must contain exactly one event.")
            for event_type, details in event.items():
                if event_type in known_events and not isinstance(details, dict):
                    raise ValueError("A known group change event must be an object.")
                message.system_event_types.append(event_type if event_type in known_events else "unsupported")
                if event_type not in known_events:
                    message.unsupported = True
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
