"""Typed Olist source contract shared by the audit, importer and CDC jobs."""
import csv
import hashlib
import json
import re
from datetime import datetime
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATASETS = ROOT / "source/datasets"
TABLES = json.loads((ROOT / "source/schema_contract.json").read_text(encoding="utf-8"))
MONEY = {"price", "freight_value", "payment_value"}
INTEGER = {
    "order_item_id", "payment_sequential", "payment_installments", "review_score",
    "product_name_lenght", "product_description_lenght", "product_photos_qty",
    "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm",
}
COORDINATE = {"geolocation_lat", "geolocation_lng"}
TIME = {
    "order_purchase_timestamp", "order_approved_at", "order_delivered_carrier_date",
    "order_delivered_customer_date", "order_estimated_delivery_date", "shipping_limit_date",
    "review_creation_date", "review_answer_timestamp",
}
TEXT = {"review_comment_title", "review_comment_message"}


def checksum(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def convert(column, value):
    if value == "":
        return None
    if column in MONEY:
        amount = Decimal(value)
        if not amount.is_finite() or amount != amount.quantize(Decimal("0.01")):
            raise ValueError("invalid currency precision")
        return amount
    if column in COORDINATE:
        coordinate = Decimal(value)
        if not coordinate.is_finite():
            raise ValueError("non-finite coordinate")
        return coordinate
    if column in INTEGER:
        return int(value)
    if column in TIME:
        return datetime.strptime(value, "%Y-%m-%d %H:%M:%S")
    if column.endswith("_zip_code_prefix"):
        if not re.fullmatch(r"[0-9]{1,5}", value):
            raise ValueError("invalid ZIP prefix")
        return value.zfill(5)
    return value


def records(table, directory=DATASETS):
    spec = TABLES[table]
    path = directory / spec["path"]
    digest = checksum(path)
    if digest != spec["sha256"]:
        raise ValueError(f"{path}: source checksum mismatch ({digest})")
    # Validate the column order before converting rows to the source schema.
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        original_header = next(reader)
        header = [field.strip() for field in original_header]
        if header != spec["columns"]:
            raise ValueError(f"{path}: unexpected CSV header {original_header}")
        for ordinal, values in enumerate(reader, start=1):
            try:
                row = {field: convert(field, value) for field, value in zip(header, values, strict=True)}
                if table == "geolocation":
                    row["source_record_id"] = f"{digest}:{ordinal}"
                if any(not row[field] for field in spec["key"]):
                    raise ValueError("empty primary key")
            except (ArithmeticError, ValueError) as error:
                raise ValueError(f"{path}: record {ordinal}: {error}") from error
            yield ordinal, row


def mysql_type(field):
    if field in MONEY:
        return "DECIMAL(18,2)"
    if field in COORDINATE:
        return "DECIMAL(19,15)"
    if field in INTEGER:
        return "INT"
    if field in TIME:
        return "DATETIME(0)"
    if field in TEXT:
        return "TEXT"
    if field.endswith("_zip_code_prefix"):
        return "CHAR(5)"
    if field.endswith("_id"):
        return "VARCHAR(96)"
    return "VARCHAR(255)"


def columns(table):
    return TABLES[table]["columns"] + (["source_record_id"] if table == "geolocation" else [])


def mysql_ddl(table):
    key = TABLES[table]["key"]
    definitions = [f"`{col}` {mysql_type(col)}{' NOT NULL' if col in key else ''}" for col in columns(table)]
    definitions.append("PRIMARY KEY (" + ", ".join(f"`{col}`" for col in key) + ")")
    return f"CREATE TABLE IF NOT EXISTS `{table}` (" + ", ".join(definitions) + ") ENGINE=InnoDB"
