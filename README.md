# health-data-etl-pipeline

**A config-driven EXTRACT → CLEAN → VALIDATE → TRANSFORM → LOAD pipeline for messy public-health data, with a data-quality report at the end.**

## Why this project

As a Data Engineer at **MPPHSCL** (Madhya Pradesh Public Health Services Corporation, a Govt of MP PSU), a large part of my job is ingesting, cleaning, transforming and validating public-health datasets — immunization sessions, drug-stock records, master data — and producing MIS outputs teams can trust. This repo is a compact, self-contained model of exactly that pipeline: it takes a deliberately messy immunization-session CSV (type errors, blanks, duplicates, bad dates, out-of-range values), runs it through declarative cleaning and validation rules, aggregates by district and month, loads the results to SQLite, and prints a data-quality report showing what came in, what was rejected and why. The whole thing is driven by a JSON config so it can be pointed at a new dataset without touching code.

## Features

- **Config-driven** — column types, date formats, case rules, value maps, fills, validation rules and the aggregation spec all live in `config.json` (YAML also supported if PyYAML is installed).
- **EXTRACT** — reads the source as raw strings (full control over coercion) and profiles null/blank coverage per column.
- **CLEAN** — trims whitespace, normalises case, applies alias maps (e.g. `PENTA → PENTAVALENT`), coerces numerics/dates/booleans, drops exact duplicates and duplicate IDs, applies fills.
- **VALIDATE** — declarative rules (`not_null`, `allowed_values`, `min`, `max`, `date_range`); failing rows are quarantined with a specific reason instead of silently dropped.
- **TRANSFORM** — group-by aggregation (district × month × vaccine) with derived metrics such as `wastage_rate`.
- **LOAD** — writes three tables to SQLite: cleaned rows, aggregates, and rejected rows.
- **REPORT** — rows in vs out, duplicates removed, reject breakdown by reason, per-column null %, and an overall load pass-rate. Optional JSON export.
- **`--demo`** runs the whole pipeline end to end on the bundled sample.

## Tech stack

- Python 3.8+
- `pandas`
- `sqlite3` (standard library)
- Optional: `PyYAML` (only for YAML configs)

## Installation

```bash
pip install -r requirements.txt
```

## Usage

Run the full pipeline on the bundled messy dataset:

```bash
python etl_pipeline.py --demo
```

Expected output:

```
======================================================================
  HEALTH DATA ETL  --  data-quality report
======================================================================
  rows in (raw)          : 30
  exact duplicates removed : 2
  duplicate ids removed    : 0
  rows after clean       : 28
  rows VALID (loaded)    : 21
  rows REJECTED          : 7
  reject breakdown:
      -  2  doses_administered is null/missing
      -  1  district is null/missing
      -  1  session_date is null/missing
      -  1  vaccine not in allowed set
      -  1  doses_administered < 0
      -  1  session_date outside 2020-01-01..2027-12-31
  aggregate rows         : 18
  raw null/blank % per column:
      district               3.3%
      doses_administered     3.3%
      ...
  SQLite output          : out/health.db
----------------------------------------------------------------------
  overall load pass-rate : 70.0%
```

Point it at your own data and export the report:

```bash
python etl_pipeline.py --config config.json --report-json out/report.json
```

Inspect the loaded tables:

```bash
sqlite3 out/health.db ".tables"
# immunization_sessions_clean
# immunization_sessions_by_district_month
# immunization_sessions_rejected
```

## Project structure

```
health-data-etl-pipeline/
├── etl_pipeline.py      # the ETL engine + CLI
├── config.json          # declarative pipeline config
├── data/
│   └── immunization_sessions_raw.csv   # messy sample (blanks, dupes, bad dates)
├── requirements.txt
├── README.md
├── LICENSE
└── .gitignore
```

## Disclaimer

For **educational and demonstration** use. The bundled immunization dataset is entirely synthetic and does not represent any real facility, district, or programme data. Adapt the validation rules and thresholds to your own data governance standards before using the pattern on real health data, and follow the applicable data-protection and confidentiality requirements.

---

Built by **Arpit Gupta** — [LinkedIn](https://linkedin.com/in/arpit-gupta-060b302a7/) · [GitHub](https://github.com/arpitgupta369)
