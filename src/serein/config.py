"""Deployment settings live outside the shared core; no implicit local lookup."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
import tomllib
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .restore_manifest import RestoreConfig


@dataclass(frozen=True)
class Settings:
    database: Path
    index: Path | None = None
    extensions: dict = field(default_factory=dict, repr=False)
    writable: bool = False
    source: dict = field(default_factory=dict, repr=False)
    embedding: dict = field(default_factory=dict, repr=False)
    recall: dict = field(default_factory=dict)
    reranker: dict = field(default_factory=dict, repr=False)
    background: dict = field(default_factory=dict, repr=False)
    mcp_tools: list[str] | None = None
    source_lifecycle: bool = False
    restore: RestoreConfig | None = field(default=None, repr=False)
    config_file: Path | None = field(default=None, repr=False, compare=False)
    restore_roots: tuple[Path, ...] = field(default=(), repr=False, compare=False)


def load_settings(path):
    configured_path = Path(path).absolute()
    path = configured_path.resolve()
    with path.open("rb") as file:
        raw = tomllib.load(file)
    unknown = raw.keys() - {"storage", "extensions", "runtime", "source", "embedding", "recall", "reranker", "background", "mcp", "restore"}
    if unknown:
        raise ValueError(f"Unknown configuration sections: {', '.join(sorted(unknown))}")
    storage = raw.get("storage", {})
    if "database" not in storage or storage.keys() - {"database", "index"}:
        raise ValueError("storage requires database and optionally index")

    declared_roots = []

    def location(value):
        target = path.parent / Path(value)
        declared_roots.append(target.parent)
        return target.resolve()

    extensions = raw.get("extensions", {})
    for name, options in extensions.items():
        if not isinstance(options, dict) or type(options.get("enabled", False)) is not bool:
            raise ValueError(f"Extension {name} requires a table with a boolean enabled setting")
    runtime = raw.get("runtime", {})
    runtime_options = {"writable", "source_lifecycle"}
    if runtime.keys() - runtime_options or any(type(runtime.get(key, False)) is not bool for key in runtime_options):
        raise ValueError("runtime supports boolean writable and source_lifecycle settings")
    source = raw.get("source", {})
    if source:
        if source.keys() - {"database", "session_ids", "system"} or not all(k in source for k in ("database", "session_ids", "system")):
            raise ValueError("source requires database, explicit session_ids, and a stable system name")
        if not source["system"] or not isinstance(source["session_ids"], list):
            raise ValueError("Source system and explicit session_ids are required")
        source = {**source, "database": location(source["database"])}
    embedding = raw.get("embedding", {})
    if embedding and (set(embedding) != {"endpoint", "api_key_env"} or not all(embedding.values())):
        raise ValueError("embedding requires endpoint and api_key_env")
    from .recall.policy import RecallPolicy
    recall = raw.get("recall", {})
    RecallPolicy.from_config(recall)
    if embedding and not recall.get('routing_file'):
        raise ValueError('Semantic recall requires recall.routing_file; prepare generic routes before enabling the provider')
    for field in ("routing_file", "germany_policy_file"):
        if recall.get(field):
            recall = {**recall, field: str(location(recall[field]))}
    reranker = raw.get("reranker", {})
    if reranker and (set(reranker) != {"endpoint", "model", "api_key_env"} or not all(isinstance(value, str) and value for value in reranker.values())):
        raise ValueError("reranker requires endpoint, model, and api_key_env")
    background = raw.get('background', {})
    if background and (set(background) != {'germany_config_file'} or not isinstance(background['germany_config_file'], str)):
        raise ValueError('background requires germany_config_file')
    if background:
        background = {'germany_config_file': str(location(background['germany_config_file']))}
    mcp = raw.get('mcp',{})
    if mcp.keys()-{'tools'} or ('tools' in mcp and
        (not isinstance(mcp['tools'],list) or any(not isinstance(t,str) for t in mcp['tools']))):
        raise ValueError('mcp.tools must be an explicit list of tool names')
    restore = None
    if "restore" in raw:
        from .restore_manifest import config_from_toml
        restore = config_from_toml(raw["restore"])
    return Settings(location(storage["database"]), location(storage["index"]) if storage.get("index") else None,
                    extensions, runtime.get("writable", False), source, embedding, recall, reranker, background, mcp.get('tools'),
                    runtime.get('source_lifecycle', False), restore, configured_path,
                    tuple(declared_roots) if restore is not None else ())
