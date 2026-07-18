#!/usr/bin/env python3
"""
health-data-etl-pipeline
========================

A small, config-driven ETL pipeline for public-health data, modelled on the
kind of ingest / clean / validate / transform / load work I do as a Data
Engineer at MPPHSCL (Madhya Pradesh Public Health Services Corporation).

Stages:
    EXTRACT   read a messy CSV as raw strings, profile null coverage
    CLEAN     trim, normalise case, coerce types, parse dates, dedupe, fill
    VALIDATE  apply declarative rules; quarantine rejected rows with reasons
    TRANSFORM aggregate valid rows by district / month / vaccine
    LOAD      write clean rows, aggregates and rejects to SQLite
    REPORT    emit a data-quality report (rows in/out, rejects, null %)

The whole pipeline is driven by a JSON (or YAML, if PyYAML is installed)
config file, so it can be repointed at a new dataset without code changes.

Author: Arpit Gupta
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
from datetime import datetime
from typing import Dict, List, Tuple

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_CONFIG = os.path.join(HERE, "config.json")


# --------------------------------------------------------------------------- #
#  Config loading (JSON always; YAML if available)
# --------------------------------------------------------------------------- #
def load_config(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        text = f.read()
    if path.lower().endswith((".yaml", ".yml")):
        try:
            import yaml  # optional
            return yaml.safe_load(text)
        except ImportError as exc:  # pragma: no cover
            raise SystemExit("PyYAML is required to read YAML configs. "
                             "Use the bundled config.json instead.") from exc
    return json.loads(text)


def _resolve(path: str) -> str:
    """Resolve a config-relative path against the project directory."""
    return path if os.path.isabs(path) else os.path.join(HERE, path)


# --------------------------------------------------------------------------- #
#  EXTRACT
# --------------------------------------------------------------------------- #
def extract(config: dict) -> Tuple[pd.DataFrame, dict]:
    src = _resolve(config["source_csv"])
    # read everything as string so WE control every type coercion
    df = pd.read_csv(src, dtype=str, keep_default_na=False)
    df = df.rename(columns=lambda c: c.strip())

    # profile null / blank coverage on the raw input
    def blank_frac(series: pd.Series) -> float:
        blanks = series.fillna("").map(lambda v: str(v).strip() == "")
        return round(100.0 * blanks.mean(), 1)

    null_profile = {c: blank_frac(df[c]) for c in df.columns}
    stats = {"rows_in": len(df), "null_profile": null_profile, "source": src}
    return df, stats


# --------------------------------------------------------------------------- #
#  CLEAN
# --------------------------------------------------------------------------- #
def _parse_dates(series: pd.Series, formats: List[str]) -> pd.Series:
    def parse_one(v):
        v = "" if v is None else str(v).strip()
        if not v:
            return pd.NaT
        for fmt in formats:
            try:
                return pd.Timestamp(datetime.strptime(v, fmt))
            except ValueError:
                continue
        return pd.NaT
    return series.map(parse_one)


def _to_bool(series: pd.Series) -> pd.Series:
    truthy = {"y", "yes", "true", "1", "t"}
    falsy = {"n", "no", "false", "0", "f"}

    def conv(v):
        s = str(v).strip().lower()
        if s in truthy:
            return True
        if s in falsy:
            return False
        return None
    return series.map(conv)


def clean(df: pd.DataFrame, config: dict) -> Tuple[pd.DataFrame, dict]:
    df = df.copy()

    # 1. trim all string-ish cells
    for c in df.columns:
        df[c] = df[c].map(lambda v: v.strip() if isinstance(v, str) else v)

    # 1b. treat blank strings as genuine nulls (so not_null rules can catch them)
    for c in config.get("string_columns", []):
        if c in df:
            df[c] = df[c].replace("", pd.NA)

    # 2. case normalisation
    for c in config.get("title_case_columns", []):
        if c in df:
            df[c] = df[c].str.title()
    for c in config.get("upper_case_columns", []):
        if c in df:
            df[c] = df[c].str.upper()

    # 3. value maps / alias normalisation
    for col, mapping in config.get("value_maps", {}).items():
        if col in df:
            df[col] = df[col].replace(mapping)

    # 4. numeric coercion (bad values -> NaN)
    for c in config.get("numeric_columns", []):
        if c in df:
            df[c] = df[c].replace("", pd.NA)
            df[c] = pd.to_numeric(df[c], errors="coerce")

    # 5. date parsing
    for c in config.get("date_columns", []):
        if c in df:
            df[c] = _parse_dates(df[c], config.get("date_formats", ["%Y-%m-%d"]))

    # 6. boolean coercion
    for c in config.get("boolean_columns", []):
        if c in df:
            df[c] = _to_bool(df[c])

    # 7. dedupe: exact duplicates then duplicate ids
    before = len(df)
    df = df.drop_duplicates()
    exact_removed = before - len(df)
    id_removed = 0
    id_col = config.get("id_column")
    if id_col and id_col in df:
        b2 = len(df)
        df = df.drop_duplicates(subset=[id_col], keep="first")
        id_removed = b2 - len(df)

    # 8. fills
    for col, val in config.get("fills", {}).items():
        if col in df:
            df[col] = df[col].fillna(val)

    df = df.reset_index(drop=True)
    stats = {
        "rows_after_clean": len(df),
        "exact_duplicates_removed": exact_removed,
        "duplicate_ids_removed": id_removed,
    }
    return df, stats


# --------------------------------------------------------------------------- #
#  VALIDATE
# --------------------------------------------------------------------------- #
def validate(df: pd.DataFrame, config: dict) -> Tuple[pd.DataFrame, pd.DataFrame, dict]:
    df = df.copy()
    reasons = pd.Series([None] * len(df), index=df.index, dtype="object")

    for rule in config.get("validations", []):
        rtype = rule["type"]
        col = rule["column"]
        if col not in df.columns:
            continue
        still_ok = reasons.isna()  # only test rows not already rejected

        if rtype == "not_null":
            fail = df[col].isna()
            msg = f"{col} is null/missing"
        elif rtype == "allowed_values":
            allowed = set(rule["values"])
            fail = ~df[col].isin(allowed) & df[col].notna()
            msg = f"{col} not in allowed set"
        elif rtype == "min":
            fail = df[col].notna() & (df[col] < rule["value"])
            msg = f"{col} < {rule['value']}"
        elif rtype == "max":
            fail = df[col].notna() & (df[col] > rule["value"])
            msg = f"{col} > {rule['value']}"
        elif rtype == "date_range":
            lo = pd.Timestamp(rule["min"])
            hi = pd.Timestamp(rule["max"])
            fail = df[col].notna() & ((df[col] < lo) | (df[col] > hi))
            msg = f"{col} outside {rule['min']}..{rule['max']}"
        else:
            continue

        newly = still_ok & fail
        reasons.loc[newly] = msg

    valid_mask = reasons.isna()
    valid = df[valid_mask].reset_index(drop=True)
    rejected = df[~valid_mask].copy()
    rejected["reject_reason"] = reasons[~valid_mask].values

    reason_counts = (rejected["reject_reason"].value_counts().to_dict()
                     if len(rejected) else {})
    stats = {"rows_valid": len(valid), "rows_rejected": len(rejected),
             "reject_reasons": reason_counts}
    return valid, rejected, stats


# --------------------------------------------------------------------------- #
#  TRANSFORM
# --------------------------------------------------------------------------- #
def transform(df: pd.DataFrame, config: dict) -> pd.DataFrame:
    spec = config.get("aggregate")
    if not spec or df.empty:
        return pd.DataFrame()
    df = df.copy()

    group_by = list(spec["group_by"])
    # derive a "month" bucket from the first date column if requested
    if "month" in group_by:
        date_col = config.get("date_columns", ["session_date"])[0]
        df["month"] = df[date_col].dt.strftime("%Y-%m")

    sum_cols = spec.get("sum", [])
    agg = (df.groupby(group_by, dropna=False)[sum_cols]
             .sum().reset_index())

    # derived columns (safe division)
    for name, expr in spec.get("derive", {}).items():
        try:
            agg[name] = agg.eval(expr)
            agg[name] = agg[name].round(3)
        except Exception:
            agg[name] = pd.NA

    return agg.sort_values(group_by).reset_index(drop=True)


# --------------------------------------------------------------------------- #
#  LOAD
# --------------------------------------------------------------------------- #
def load(valid: pd.DataFrame, agg: pd.DataFrame, rejected: pd.DataFrame,
         config: dict) -> str:
    out_db = _resolve(config["output_db"])
    os.makedirs(os.path.dirname(out_db), exist_ok=True)
    name = config.get("dataset_name", "dataset")

    # stringify datetimes so SQLite stores something readable
    v = valid.copy()
    for c in config.get("date_columns", []):
        if c in v:
            v[c] = v[c].dt.strftime("%Y-%m-%d")

    conn = sqlite3.connect(out_db)
    try:
        v.to_sql(f"{name}_clean", conn, if_exists="replace", index=False)
        if not agg.empty:
            agg.to_sql(f"{name}_by_district_month", conn,
                       if_exists="replace", index=False)
        if not rejected.empty:
            r = rejected.copy()
            for c in config.get("date_columns", []):
                if c in r:
                    r[c] = r[c].astype(str)
            r.to_sql(f"{name}_rejected", conn, if_exists="replace", index=False)
        conn.commit()
    finally:
        conn.close()
    return out_db


# --------------------------------------------------------------------------- #
#  REPORT
# --------------------------------------------------------------------------- #
def build_report(estats, cstats, vstats, agg, out_db) -> dict:
    return {
        "source": estats["source"],
        "rows_in": estats["rows_in"],
        "exact_duplicates_removed": cstats["exact_duplicates_removed"],
        "duplicate_ids_removed": cstats["duplicate_ids_removed"],
        "rows_after_clean": cstats["rows_after_clean"],
        "rows_valid_loaded": vstats["rows_valid"],
        "rows_rejected": vstats["rows_rejected"],
        "reject_reasons": vstats["reject_reasons"],
        "aggregate_rows": int(len(agg)),
        "raw_null_percent": estats["null_profile"],
        "output_db": out_db,
    }


def print_report(rep: dict) -> None:
    print("=" * 70)
    print("  HEALTH DATA ETL  --  data-quality report")
    print("=" * 70)
    print(f"  source                 : {rep['source']}")
    print(f"  rows in (raw)          : {rep['rows_in']}")
    print(f"  exact duplicates removed : {rep['exact_duplicates_removed']}")
    print(f"  duplicate ids removed    : {rep['duplicate_ids_removed']}")
    print(f"  rows after clean       : {rep['rows_after_clean']}")
    print(f"  rows VALID (loaded)    : {rep['rows_valid_loaded']}")
    print(f"  rows REJECTED          : {rep['rows_rejected']}")
    if rep["reject_reasons"]:
        print("  reject breakdown:")
        for reason, n in rep["reject_reasons"].items():
            print(f"      - {n:>2}  {reason}")
    print(f"  aggregate rows         : {rep['aggregate_rows']}")
    print("  raw null/blank % per column:")
    for col, pct in rep["raw_null_percent"].items():
        bar = "#" * int(pct / 5)
        print(f"      {col:<20} {pct:>5.1f}%  {bar}")
    print(f"  SQLite output          : {rep['output_db']}")
    pass_rate = (100.0 * rep["rows_valid_loaded"] / rep["rows_in"]
                 if rep["rows_in"] else 0.0)
    print("-" * 70)
    print(f"  overall load pass-rate : {pass_rate:.1f}%")


# --------------------------------------------------------------------------- #
#  Orchestration
# --------------------------------------------------------------------------- #
def run_pipeline(config: dict, report_json: str = None) -> dict:
    df_raw, estats = extract(config)
    df_clean, cstats = clean(df_raw, config)
    valid, rejected, vstats = validate(df_clean, config)
    agg = transform(valid, config)
    out_db = load(valid, agg, rejected, config)
    rep = build_report(estats, cstats, vstats, agg, out_db)
    print_report(rep)
    if report_json:
        with open(report_json, "w", encoding="utf-8") as f:
            json.dump(rep, f, indent=2)
        print(f"  [report json] {report_json}")
    return rep


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Config-driven ETL pipeline for public-health data.")
    p.add_argument("--config", default=DEFAULT_CONFIG,
                   help="Path to the pipeline config (JSON or YAML).")
    p.add_argument("--report-json", help="Also write the data-quality report to this file.")
    p.add_argument("--demo", action="store_true",
                   help="Run the full pipeline on the bundled config + sample CSV.")
    return p


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    cfg_path = DEFAULT_CONFIG if args.demo else args.config
    config = load_config(cfg_path)
    run_pipeline(config, report_json=args.report_json)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
