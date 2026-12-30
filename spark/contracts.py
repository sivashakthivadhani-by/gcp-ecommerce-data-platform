"""Data contract loading and schema drift detection. No Spark, so Airflow can use it too."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import yaml


class BreakingSchemaChange(Exception):
    pass


@dataclass(frozen=True)
class Contract:
    source: str
    format: str
    key: tuple[str, ...]
    quarantine_threshold: float
    columns: tuple[dict, ...]

    @property
    def required_header(self) -> list[str]:
        return [c["name"] for c in self.columns if not c.get("optional")]

    def check_header(self, header: list[str]) -> list[str]:
        """Return new columns (additive change); raise if an agreed column is gone."""
        missing = [name for name in self.required_header if name not in header]
        known = {c["name"] for c in self.columns}
        added = [name for name in header if name not in known]
        if missing:
            raise BreakingSchemaChange(
                f"source '{self.source}': required column(s) {', '.join(missing)} missing"
                + (f"; unexpected column(s) {', '.join(added)}" if added else "")
            )
        return added


def load_contract(folder: str | Path, source: str) -> Contract:
    data = yaml.safe_load((Path(folder) / f"{source}.yaml").read_text(encoding="utf-8"))
    return Contract(
        source=data["source"],
        format=data["format"],
        key=tuple(data["key"]),
        quarantine_threshold=float(data["quarantine_threshold"]),
        columns=tuple(data["columns"]),
    )
