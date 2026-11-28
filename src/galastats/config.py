"""Configuration and output-path safeguards."""

from dataclasses import dataclass
from pathlib import Path
import tomllib


@dataclass(frozen=True)
class Target:
    chat_id: str
    known_names: tuple[str, ...] = ()


@dataclass(frozen=True)
class IdentityMapping:
    source: str
    source_identity_id: str
    person_id: str
    display_name: str


@dataclass(frozen=True)
class Config:
    source: Path
    database: Path
    report: Path
    targets: tuple[Target, ...]
    log_level: str
    identity_mappings: tuple[IdentityMapping, ...] = ()


def load_config(path: Path | None) -> Config:
    data = {}
    if path is None and Path("config.toml").is_file():
        path = Path("config.toml")
    if path:
        with path.open("rb") as stream:
            data = tomllib.load(stream)
    entries = data.get("target_groups", [])
    targets = tuple(
        Target(str(item["chat_id"]), tuple(item.get("known_names", [])))
        for item in entries if item.get("enabled", True) and item.get("source") == "signal"
    )
    if len({t.chat_id for t in targets}) != len(targets):
        raise ValueError("Configured Signal target chat IDs must be distinct.")
    mappings = tuple(
        IdentityMapping(item["source"], item["source_identity_id"], item["person_id"], item["display_name"])
        for item in data.get("identity_mappings", [])
    )
    if len({(m.source, m.source_identity_id) for m in mappings}) != len(mappings):
        raise ValueError("An identity may only be mapped once.")
    return Config(
        Path(data.get("source_file", "raw/main.jsonl")),
        Path(data.get("database_file", "processed/galastats.sqlite")),
        Path(data.get("report_file", "processed/import-report.json")),
        targets,
        str(data.get("log_level", "INFO")).upper(),
        mappings,
    )


def check_output_paths(config: Config) -> None:
    source = config.source.resolve()
    protected = (source.parent, Path("raw").resolve(), (Path(__file__).resolve().parents[2] / "raw").resolve())
    database = config.database.resolve()
    report = config.report.resolve()
    if database == report:
        raise ValueError("Database and report paths must differ.")
    for path in (database, report):
        if any(path == directory or directory in path.parents for directory in protected):
            raise ValueError("Output paths must not be in the source directory or raw directory.")
