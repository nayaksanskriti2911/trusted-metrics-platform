"""Data contracts: what a team promises about a feed, checked on every batch (SPEC-001 AC-1, AC-2, AC-5)."""
from pathlib import Path
from typing import Literal

import pandas as pd
import yaml
from pydantic import BaseModel, Field, model_validator

ROOT = Path(__file__).resolve().parents[2]
CONTRACTS_DIR = ROOT / "contracts"

Type = Literal["string", "int", "float", "date"]


class Column(BaseModel):
    name: str
    type: Type
    nullable: bool = True
    min: float | None = None
    max: float | None = None
    allowed: list[str] | None = None
    pii: bool = False


class Contract(BaseModel):
    name: str = Field(pattern=r"^[a-z][a-z0-9_]*$")
    version: str = Field(pattern=r"^\d+\.\d+\.\d+$")
    owner: str
    description: str = ""
    partition_key: str
    primary_key: list[str]
    freshness_hours: int = Field(gt=0)
    columns: list[Column]

    @model_validator(mode="after")
    def _keys_exist(self):
        names = {c.name for c in self.columns}
        missing = ({self.partition_key} | set(self.primary_key)) - names
        if missing:
            raise ValueError(f"keys not in columns: {sorted(missing)}")
        if any(c.pii for c in self.columns if c.name in self.primary_key):
            raise ValueError("a PII column cannot be part of the primary key")
        return self

    @property
    def major(self) -> int:
        return int(self.version.split(".")[0])

    @property
    def published_columns(self) -> list[str]:
        return [c.name for c in self.columns if not c.pii]


def load_contract(path) -> Contract:
    return Contract.model_validate(yaml.safe_load(Path(path).read_text()))


def load_all(directory=CONTRACTS_DIR) -> dict[str, Contract]:
    return {c.name: c for c in (load_contract(p) for p in sorted(Path(directory).glob("*.yaml")))}


# ----------------------------------------------------------------------------- batch validation
def validate_batch(df: pd.DataFrame, contract: Contract, ds: str) -> list[str]:
    """Return every violation found (empty list = the batch honours its contract)."""
    errors = []
    expected = [c.name for c in contract.columns]
    missing = [c for c in expected if c not in df.columns]
    extra = [c for c in df.columns if c not in expected]
    if missing:
        errors.append(f"missing columns: {missing}")
    if extra:
        errors.append(f"unexpected columns: {extra}")
    if missing:
        return errors  # type/range checks would be noise
    if df.empty:
        return errors + ["empty batch"]
    for col in contract.columns:
        s = df[col.name]
        nulls = int(s.isna().sum())
        if nulls and not col.nullable:
            errors.append(f"{col.name}: {nulls} nulls in non-nullable column")
        v = s.dropna()
        if col.type in ("int", "float"):
            num = pd.to_numeric(v, errors="coerce")
            bad = int(num.isna().sum())
            if bad:
                errors.append(f"{col.name}: {bad} non-numeric values")
            if col.type == "int" and ((num.dropna() % 1) != 0).any():
                errors.append(f"{col.name}: non-integer values")
            if col.min is not None and (num < col.min).any():
                errors.append(f"{col.name}: {int((num < col.min).sum())} values below {col.min}")
            if col.max is not None and (num > col.max).any():
                errors.append(f"{col.name}: {int((num > col.max).sum())} values above {col.max}")
        if col.type == "date":
            parsed = pd.to_datetime(v, errors="coerce", format="%Y-%m-%d")
            if parsed.isna().any():
                errors.append(f"{col.name}: invalid dates")
        if col.allowed is not None:
            bad = sorted(set(v.astype(str)) - set(col.allowed))
            if bad:
                errors.append(f"{col.name}: values not allowed {bad[:5]}")
    if (df[contract.partition_key].astype(str) != ds).any():
        errors.append(f"{contract.partition_key}: rows outside partition {ds}")
    dups = int(df.duplicated(subset=contract.primary_key).sum())
    if dups:
        errors.append(f"primary key {contract.primary_key}: {dups} duplicate rows")
    return errors


# ----------------------------------------------------------------------------- evolution
def breaking_changes(old: Contract, new: Contract) -> list[str]:
    """Changes that can break consumers (AC-5)."""
    o = {c.name: c for c in old.columns}
    n = {c.name: c for c in new.columns}
    out = [f"removed column {k}" for k in o if k not in n]
    for k in o.keys() & n.keys():
        if o[k].type != n[k].type:
            out.append(f"type of {k} changed {o[k].type} -> {n[k].type}")
        if o[k].nullable and not n[k].nullable:
            out.append(f"{k} became required")
    out += [f"new required column {k}" for k, c in n.items() if k not in o and not c.nullable]
    if old.primary_key != new.primary_key:
        out.append("primary key changed")
    return out


def check_evolution(old: Contract, new: Contract) -> list[str]:
    """Empty list if the new version is acceptable; otherwise the reasons it is rejected."""
    breaks = breaking_changes(old, new)
    if breaks and new.major <= old.major:
        return [f"breaking change without major version bump ({old.version} -> {new.version}): {b}" for b in breaks]
    return []
