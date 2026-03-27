#!/usr/bin/env python3
"""
Informatica EDC – Custom Lineage Generator
==========================================
Genera il file CSV custom lineage da importare in Informatica EDC
per mappare tabelle/colonne Oracle con tabelle/colonne di Microsoft Fabric Lakehouse.

Uso:
    python generate_lineage.py                         # usa config.yaml di default
    python generate_lineage.py --config my_config.yaml
    python generate_lineage.py --upload                # genera + upload via REST API
    python generate_lineage.py --level column          # forza granularità colonna
"""

import argparse
import csv
import logging
import os
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import yaml

# Dipendenze opzionali – installare con: pip install -r requirements.txt
try:
    import pandas as pd
except ImportError:
    print("Errore: pandas non installato. Eseguire: pip install pandas openpyxl")
    sys.exit(1)

try:
    import requests
    REQUESTS_AVAILABLE = True
except ImportError:
    REQUESTS_AVAILABLE = False

# ─────────────────────────────────────────────────────────────────────────────
# Configurazione logging
# ─────────────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────────────────────
# Dataclass di configurazione
# ─────────────────────────────────────────────────────────────────────────────
@dataclass
class EdcConfig:
    oracle_resource_name: str
    fabric_resource_name: str
    path_separator: str = "/"
    lineage_level: str = "table"  # "table" | "column"


@dataclass
class EdcApiConfig:
    base_url: str
    username: str
    password: str
    verify_ssl: bool = True
    timeout_seconds: int = 60


@dataclass
class InputConfig:
    file_path: str
    sheet_name: str = "Mappings"
    col_oracle_schema: str = "ORACLE_SCHEMA"
    col_oracle_table: str = "ORACLE_TABLE"
    col_oracle_column: str = "ORACLE_COLUMN"
    col_fabric_schema: str = "FABRIC_SCHEMA"
    col_fabric_table: str = "FABRIC_TABLE"
    col_fabric_column: str = "FABRIC_COLUMN"


@dataclass
class OutputConfig:
    directory: str = "output"
    lineage_csv: str = "custom_lineage.csv"
    report_csv: str = "lineage_report.csv"


@dataclass
class AssociationsConfig:
    table_to_table: str = "core.DataSetDataFlow"
    column_to_column: str = "core.DirectionalDataFlow"


@dataclass
class AppConfig:
    edc: EdcConfig
    edc_api: EdcApiConfig
    input: InputConfig
    output: OutputConfig
    associations: AssociationsConfig


# ─────────────────────────────────────────────────────────────────────────────
# Caricamento configurazione
# ─────────────────────────────────────────────────────────────────────────────
def load_config(config_path: str) -> AppConfig:
    with open(config_path, "r", encoding="utf-8") as f:
        raw = yaml.safe_load(f)

    edc_raw = raw.get("edc", {})
    api_raw = raw.get("edc_api", {})
    inp_raw = raw.get("input", {})
    out_raw = raw.get("output", {})
    assoc_raw = raw.get("associations", {})
    col_raw = inp_raw.get("columns", {})

    # La password può essere sovrascitta da variabile d'ambiente
    password = os.environ.get("EDC_PASSWORD") or api_raw.get("password", "")

    return AppConfig(
        edc=EdcConfig(
            oracle_resource_name=edc_raw["oracle_resource_name"],
            fabric_resource_name=edc_raw["fabric_resource_name"],
            path_separator=edc_raw.get("path_separator", "/"),
            lineage_level=edc_raw.get("lineage_level", "table"),
        ),
        edc_api=EdcApiConfig(
            base_url=api_raw.get("base_url", ""),
            username=api_raw.get("username", ""),
            password=password,
            verify_ssl=api_raw.get("verify_ssl", True),
            timeout_seconds=api_raw.get("timeout_seconds", 60),
        ),
        input=InputConfig(
            file_path=inp_raw.get("file_path", "input/mappings.xlsx"),
            sheet_name=inp_raw.get("sheet_name", "Mappings"),
            col_oracle_schema=col_raw.get("oracle_schema", "ORACLE_SCHEMA"),
            col_oracle_table=col_raw.get("oracle_table", "ORACLE_TABLE"),
            col_oracle_column=col_raw.get("oracle_column", "ORACLE_COLUMN"),
            col_fabric_schema=col_raw.get("fabric_schema", "FABRIC_SCHEMA"),
            col_fabric_table=col_raw.get("fabric_table", "FABRIC_TABLE"),
            col_fabric_column=col_raw.get("fabric_column", "FABRIC_COLUMN"),
        ),
        output=OutputConfig(
            directory=out_raw.get("directory", "output"),
            lineage_csv=out_raw.get("lineage_csv", "custom_lineage.csv"),
            report_csv=out_raw.get("report_csv", "lineage_report.csv"),
        ),
        associations=AssociationsConfig(
            table_to_table=assoc_raw.get("table_to_table", "core.DataSetDataFlow"),
            column_to_column=assoc_raw.get("column_to_column", "core.DirectionalDataFlow"),
        ),
    )


# ─────────────────────────────────────────────────────────────────────────────
# Lettura file di input
# ─────────────────────────────────────────────────────────────────────────────
def read_mappings(cfg: InputConfig) -> pd.DataFrame:
    path = Path(cfg.file_path)
    if not path.exists():
        raise FileNotFoundError(f"File di input non trovato: {path.resolve()}")

    suffix = path.suffix.lower()
    if suffix in (".xlsx", ".xls"):
        df = pd.read_excel(path, sheet_name=cfg.sheet_name, dtype=str)
        log.info("Letto file Excel: %s (foglio: %s) – %d righe", path, cfg.sheet_name, len(df))
    elif suffix == ".csv":
        df = pd.read_csv(path, dtype=str)
        log.info("Letto file CSV: %s – %d righe", path, len(df))
    else:
        raise ValueError(f"Formato file non supportato: {suffix}. Usare .xlsx, .xls o .csv")

    # Rimuove spazi bianchi da tutte le celle
    df = df.apply(lambda col: col.str.strip() if col.dtype == "object" else col)
    # Sostituisce NaN con stringa vuota
    df = df.fillna("")
    return df


def validate_columns(df: pd.DataFrame, cfg: InputConfig, lineage_level: str) -> None:
    required = [
        cfg.col_oracle_schema, cfg.col_oracle_table,
        cfg.col_fabric_schema, cfg.col_fabric_table,
    ]
    if lineage_level == "column":
        required += [cfg.col_oracle_column, cfg.col_fabric_column]

    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(
            f"Colonne mancanti nel file di input: {missing}\n"
            f"Colonne trovate: {list(df.columns)}"
        )


# ─────────────────────────────────────────────────────────────────────────────
# Generazione righe lineage
# ─────────────────────────────────────────────────────────────────────────────
@dataclass
class LineageRow:
    association: str
    from_connection: str
    to_connection: str
    from_object: str
    to_object: str


def build_object_path(sep: str, *parts: str) -> str:
    """Costruisce il path EDC concatenando le parti non vuote."""
    return sep.join(p for p in parts if p)


def generate_lineage_rows(
    df: pd.DataFrame,
    cfg: AppConfig,
    lineage_level: str,
) -> list[LineageRow]:
    rows: list[LineageRow] = []
    sep = cfg.edc.path_separator
    oracle_res = cfg.edc.oracle_resource_name
    fabric_res = cfg.edc.fabric_resource_name
    assoc = cfg.associations
    inp = cfg.input

    # Traccia le coppie tabella già elaborate per evitare duplicati
    seen_tables: set[tuple[str, str]] = set()

    for _, row in df.iterrows():
        o_schema = row.get(inp.col_oracle_schema, "").strip()
        o_table = row.get(inp.col_oracle_table, "").strip()
        f_schema = row.get(inp.col_fabric_schema, "").strip()
        f_table = row.get(inp.col_fabric_table, "").strip()
        o_col = row.get(inp.col_oracle_column, "").strip()
        f_col = row.get(inp.col_fabric_column, "").strip()

        # Valori obbligatori
        if not all([o_schema, o_table, f_schema, f_table]):
            log.warning("Riga ignorata – valori obbligatori mancanti: %s", dict(row))
            continue

        table_pair = (
            build_object_path(sep, o_schema, o_table),
            build_object_path(sep, f_schema, f_table),
        )

        # Lineage tabella (una sola volta per coppia)
        if table_pair not in seen_tables:
            rows.append(LineageRow(
                association=assoc.table_to_table,
                from_connection=oracle_res,
                to_connection=fabric_res,
                from_object=table_pair[0],
                to_object=table_pair[1],
            ))
            seen_tables.add(table_pair)

        # Lineage colonna
        if lineage_level == "column" and o_col and f_col:
            rows.append(LineageRow(
                association=assoc.column_to_column,
                from_connection=oracle_res,
                to_connection=fabric_res,
                from_object=build_object_path(sep, o_schema, o_table, o_col),
                to_object=build_object_path(sep, f_schema, f_table, f_col),
            ))

    return rows


# ─────────────────────────────────────────────────────────────────────────────
# Scrittura output CSV
# ─────────────────────────────────────────────────────────────────────────────
EDC_CSV_HEADERS = ["Association", "From Connection", "To Connection", "From Object", "To Object"]


def write_lineage_csv(rows: list[LineageRow], output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(EDC_CSV_HEADERS)
        for r in rows:
            writer.writerow([r.association, r.from_connection, r.to_connection, r.from_object, r.to_object])
    log.info("CSV lineage scritto: %s (%d righe)", output_path, len(rows))


def write_report_csv(rows: list[LineageRow], df_input: pd.DataFrame, output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    table_rows = [r for r in rows if r.association != "core.DirectionalDataFlow"]
    col_rows = [r for r in rows if r.association == "core.DirectionalDataFlow"]

    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["Metrica", "Valore"])
        writer.writerow(["Righe input totali", len(df_input)])
        writer.writerow(["Lineage tabella generati", len(table_rows)])
        writer.writerow(["Lineage colonna generati", len(col_rows)])
        writer.writerow(["Totale righe CSV output", len(rows)])
    log.info("Report scritto: %s", output_path)


# ─────────────────────────────────────────────────────────────────────────────
# Upload via REST API EDC
# ─────────────────────────────────────────────────────────────────────────────
def upload_lineage_via_api(csv_path: Path, api_cfg: EdcApiConfig) -> None:
    if not REQUESTS_AVAILABLE:
        raise ImportError("Il modulo 'requests' non è installato. Eseguire: pip install requests")

    session = requests.Session()
    session.auth = (api_cfg.username, api_cfg.password)
    session.verify = api_cfg.verify_ssl
    session.headers.update({"Accept": "application/json"})

    # Endpoint EDC per import custom lineage
    url = f"{api_cfg.base_url.rstrip('/')}/access/2/catalog/lineage/customlineage"

    log.info("Upload custom lineage verso: %s", url)
    with open(csv_path, "rb") as csv_file:
        response = session.post(
            url,
            files={"file": (csv_path.name, csv_file, "text/csv")},
            timeout=api_cfg.timeout_seconds,
        )

    if response.ok:
        log.info("Upload completato con successo – HTTP %d", response.status_code)
        try:
            log.info("Risposta EDC: %s", response.json())
        except Exception:
            log.info("Risposta EDC: %s", response.text[:500])
    else:
        log.error("Upload fallito – HTTP %d: %s", response.status_code, response.text[:1000])
        response.raise_for_status()


# ─────────────────────────────────────────────────────────────────────────────
# Entrypoint
# ─────────────────────────────────────────────────────────────────────────────
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Genera custom lineage CSV per Informatica EDC (Oracle → Fabric Lakehouse)"
    )
    parser.add_argument(
        "--config", default="config.yaml",
        help="Percorso al file di configurazione YAML (default: config.yaml)"
    )
    parser.add_argument(
        "--upload", action="store_true",
        help="Carica il CSV generato su EDC via REST API"
    )
    parser.add_argument(
        "--level", choices=["table", "column"], default=None,
        help="Forza il livello di granularità del lineage (sovrascrive config.yaml)"
    )
    parser.add_argument(
        "--input", default=None,
        help="Percorso al file di input (sovrascrive input.file_path in config.yaml)"
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    # 1. Carica configurazione
    log.info("Caricamento configurazione: %s", args.config)
    cfg = load_config(args.config)

    # Override da argomenti CLI
    if args.level:
        cfg.edc.lineage_level = args.level
    if args.input:
        cfg.input.file_path = args.input

    lineage_level = cfg.edc.lineage_level
    log.info("Livello lineage: %s", lineage_level)
    log.info("Risorsa Oracle EDC:  %s", cfg.edc.oracle_resource_name)
    log.info("Risorsa Fabric EDC:  %s", cfg.edc.fabric_resource_name)

    # 2. Legge file di input
    df = read_mappings(cfg.input)
    validate_columns(df, cfg.input, lineage_level)

    # 3. Genera righe lineage
    rows = generate_lineage_rows(df, cfg, lineage_level)
    log.info("Righe lineage generate: %d", len(rows))

    if not rows:
        log.warning("Nessuna riga di lineage generata. Verificare il file di input.")
        sys.exit(0)

    # 4. Scrive output
    out_dir = Path(cfg.output.directory)
    lineage_csv_path = out_dir / cfg.output.lineage_csv
    report_csv_path = out_dir / cfg.output.report_csv

    write_lineage_csv(rows, lineage_csv_path)
    write_report_csv(rows, df, report_csv_path)

    # 5. Upload opzionale via API
    if args.upload:
        upload_lineage_via_api(lineage_csv_path, cfg.edc_api)

    log.info("Completato. File CSV pronto per import EDC: %s", lineage_csv_path.resolve())


if __name__ == "__main__":
    main()
