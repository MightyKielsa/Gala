"""Command-line entry point for local, private imports."""

import argparse
from dataclasses import replace
import json
import logging
from pathlib import Path
import sqlite3
import sys

from galastats.adapters.signal import SignalAdapter
from galastats.config import Target, check_output_paths, load_config
from galastats.importer import connect, import_signal


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Import and inspect local conversation data.")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("validate-signal", "list-groups", "import-signal", "report",
                 "show-group-history", "show-membership-history"):
        sub = commands.add_parser(name)
        sub.add_argument("--config", type=Path, help="Local TOML configuration file")
        sub.add_argument("--source", type=Path, help="Signal JSONL input path")
        sub.add_argument("--database", type=Path, help="SQLite database path")
        sub.add_argument("--report-path", type=Path, help="Import report output path")
        sub.add_argument("--chat-id", action="append", help="Target chat ID; repeat for multiple targets")
        sub.add_argument("--log-level", help="Python logging level")
    args = parser.parse_args(argv)
    try:
        config = load_config(args.config)
        targets = tuple(Target(x) for x in args.chat_id) if args.chat_id else config.targets
        if len({t.chat_id for t in targets}) != len(targets):
            raise ValueError("Target chat IDs must be distinct.")
        if not targets and args.command not in ("list-groups", "report"):
            raise ValueError("Configure at least one enabled Signal target or provide --chat-id.")
        config = replace(config, source=args.source or config.source, database=args.database or config.database,
                         report=args.report_path or config.report, targets=targets,
                         log_level=(args.log_level or config.log_level).upper())
        level = logging.getLevelNamesMapping().get(config.log_level)
        if not isinstance(level, int):
            raise ValueError("Invalid logging level.")
        logging.basicConfig(level=level)
        if args.command in ("validate-signal", "list-groups"):
            adapter = SignalAdapter(config.source, () if args.command == "list-groups" else config.targets)
            adapter.scan()
            if args.command == "validate-signal":
                result = {
                    "source_records": adapter.total_records, "source_record_types": dict(adapter.source_counts),
                    "targets": [
                        {"chat_id": target.chat_id, "target_records": adapter.target_counts[target.chat_id],
                         "known_name_matches_snapshot": adapter.groups[target.chat_id].current_name in target.known_names
                         if target.known_names else None}
                        for target in config.targets
                    ],
                    "note": "Metadata and JSON syntax checked; target message parsing occurs during import.",
                }
            else:
                result = [
                    {"chat_id": chat_id, "name": recipient["group"].get("snapshot", {}).get("title", {}).get("title")}
                    for chat_id, chat in adapter.chats.items()
                    if (recipient := adapter.recipients.get(str(chat.get("recipientId")))) and "group" in recipient
                ]
        elif args.command == "import-signal":
            result = import_signal(config)
        else:
            check_output_paths(config)
            if not config.database.is_file():
                raise ValueError("Database does not exist; import first.")
            db = connect(config.database)
            try:
                if args.command == "report":
                    row = db.execute("SELECT report_json FROM import_runs WHERE status='completed' ORDER BY rowid DESC LIMIT 1").fetchone()
                    if not row:
                        raise ValueError("No completed import report exists.")
                    result = json.loads(row[0])
                else:
                    group_ids = [f"signal:chat:{t.chat_id}" for t in config.targets]
                    placeholders = ",".join("?" for _ in group_ids)
                    if args.command == "show-group-history":
                        result = [dict(row) for row in db.execute(
                            f"SELECT * FROM group_name_history WHERE group_id IN ({placeholders}) ORDER BY rowid", group_ids)]
                    else:
                        result = {}
                        for label, table in (("events", "group_membership_events"),
                                             ("observations", "group_membership_observations"),
                                             ("periods", "group_membership_periods")):
                            result[label] = [dict(row) for row in db.execute(
                                f"SELECT * FROM {table} WHERE group_id IN ({placeholders}) ORDER BY rowid", group_ids)]
            finally:
                db.close()
        print(json.dumps(result, indent=2))
        return 0
    except (ValueError, OSError, sqlite3.Error, KeyError) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
