"""Load and validate the pipeline metadata (metadata/tables.yml).

The metadata file is the single source of truth. Everything else in this
project — Airflow DAGs, BigQuery DDL, validation rules, the pipeline graph —
is *derived* from it. Adding a new source table means editing YAML, not code.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

import yaml


@dataclass
class Source:
    name: str
    type: str = "file"
    path: Optional[str] = None
    api_url: Optional[str] = None
    api_key_field: Optional[str] = None
    enabled: bool = True
    scd_type: int = 1
    primary_key: Optional[str] = None
    silver_table: Optional[str] = None
    snapshots: List[Dict[str, Any]] = field(default_factory=list)
    clean: Dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "Source":
        return cls(
            name=d.get("name"),
            type=d.get("type", "file"),
            path=d.get("path"),
            api_url=d.get("api_url"),
            api_key_field=d.get("api_key_field"),
            enabled=bool(d.get("enabled", True)),
            scd_type=int(d.get("scd_type", 1)),
            primary_key=d.get("primary_key"),
            silver_table=d.get("silver_table"),
            snapshots=d.get("snapshots", []) or [],
            clean=d.get("clean", {}) or {},
        )


@dataclass
class Gold:
    name: str
    kind: str
    inputs: List[str] = field(default_factory=list)
    config: Dict[str, Any] = field(default_factory=dict)


@dataclass
class Metadata:
    raw: Dict[str, Any]
    sources: List[Source]
    golds: List[Gold]
    checks: Dict[str, List[Dict[str, Any]]]

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "Metadata":
        sources = [Source.from_dict(s) for s in d.get("sources", []) or []]
        golds = [
            Gold(
                name=g.get("name"),
                kind=g.get("kind", "category_summary"),
                inputs=g.get("inputs", []) or [],
                config=g.get("config", {}) or {},
            )
            for g in d.get("golds", []) or []
        ]
        checks = {k: (v or []) for k, v in (d.get("checks", {}) or {}).items()}
        return cls(raw=d, sources=sources, golds=golds, checks=checks)

    # Convenience lookups -------------------------------------------------
    def by_name(self, name: str) -> Optional[Source]:
        for s in self.sources:
            if s.name == name:
                return s
        return None

    def scd2_sources(self) -> List[Source]:
        return [s for s in self.sources if s.scd_type == 2]

    def active_files(self) -> List[Source]:
        """File sources that are enabled (the demo data the pipeline will load)."""
        return [s for s in self.sources if s.type == "file" and s.enabled]

    def silver_table_of(self, source: Source) -> str:
        return source.silver_table or (source.name + ("_scd2" if source.scd_type == 2 else "_clean"))


def load(path: str) -> Metadata:
    """Parse `path` (a YAML file) into a validated `Metadata` object."""
    with open(path, "r", encoding="utf-8") as fh:
        raw = yaml.safe_load(fh) or {}
    md = Metadata.from_dict(raw)

    # Light sanity checks up front so typos fail fast, not mid-pipeline.
    seen = set()
    for s in md.sources:
        if not s.name:
            raise ValueError(f"source without a name: {s!r}")
        if s.name in seen:
            raise ValueError(f"duplicate source name: {s.name!r}")
        seen.add(s.name)
        if s.scd_type == 2 and not s.primary_key:
            raise ValueError(f"SCD-2 source {s.name!r} must declare a primary_key")
        if s.scd_type == 2 and not s.snapshots:
            raise ValueError(f"SCD-2 source {s.name!r} must declare snapshots")
    return md
