"""Back up a project PostgreSQL catalog and verify an independent database restore."""
import argparse
import hashlib
import json
import re
import subprocess
from pathlib import Path


CATALOGS = {
    "hms": ("ecommerce-lakehouse-hms-db-1", "", {"databases": "DBS", "tables": "TBLS", "storage_descriptors": "SDS"}),
    "openmetadata": ("ecommerce-openmetadata-db", "openmetadata_db", {
        "tables": "table_entity", "pipelines": "pipeline_entity", "relationships": "entity_relationship",
        "glossary_terms": "glossary_term_entity", "quality_cases": "test_case",
    }),
}


def native(container, command, *args, content=None):
    return subprocess.check_output(["docker", "--context", "default", "exec", "-i", container, "sh", "-ec",
                                    command, "catalog-backup", *args], input=content)


def count_objects(container, database, tables):
    sql = "SELECT " + ", ".join(f'(SELECT COUNT(*) FROM "{table}")' for table in tables.values())
    output = native(container, 'exec psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "${1:-$POSTGRES_DB}" -At -c "$2"',
                    database, sql).decode().strip().split("|")
    return dict(zip(tables, map(int, output), strict=True))


def rehearse(artifact, restore_database=None, component="hms"):
    if restore_database and not re.fullmatch(r"[a-z][a-z0-9_]{0,54}_restore", restore_database):
        raise ValueError("Use a new PostgreSQL database name ending in _restore")
    container, source_database, tables = CATALOGS[component]
    expected = count_objects(container, source_database, tables)
    content = native(container, 'exec pg_dump -U "$POSTGRES_USER" -d "${1:-$POSTGRES_DB}" -Fc', source_database)
    if not content.startswith(b"PGDMP"):
        raise RuntimeError("PostgreSQL did not supply a custom-format backup")
    with artifact.open("xb") as stream:
        stream.write(content)
    result = {"bytes": len(content), "sha256": hashlib.sha256(content).hexdigest(), "source": expected}
    if restore_database:
        native(container, 'exec createdb -U "$POSTGRES_USER" "$1"', restore_database)
        native(container, 'exec pg_restore -U "$POSTGRES_USER" --exit-on-error --single-transaction -d "$1"',
               restore_database, content=artifact.read_bytes())
        restored = count_objects(container, restore_database, tables)
        if restored != expected or count_objects(container, source_database, tables) != expected:
            raise RuntimeError("Catalog counts differ from the backup boundary")
        result.update(restore_database=restore_database, restored=restored)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifact", type=Path)
    parser.add_argument("--restore-database")
    parser.add_argument("--component", choices=CATALOGS, default="hms")
    args = parser.parse_args()
    print(json.dumps(rehearse(args.artifact, args.restore_database, args.component), indent=2))
