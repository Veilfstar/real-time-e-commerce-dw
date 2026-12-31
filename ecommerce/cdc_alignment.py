"""Establish a binlog position only when the idle test source equals its ODS replica."""
import os
from itertools import zip_longest

from pymysql.cursors import SSCursor

from . import semantic, warehouse
from .compatibility import admin
from .source import TABLES, columns


def compare(source, lake, table):
    count = 0
    for left, right in zip_longest(source, lake):
        if left != right:
            raise RuntimeError(f"{table}: MySQL and ODS differ at row {count + 1}, refusing offset change")
        count += 1
    if not count:
        raise RuntimeError(f"{table}: empty source, refusing offset change")
    return count


def verify(tables):
    db = warehouse.identifier(os.environ["MYSQL_DATABASE"])
    catalog = warehouse.identifier(os.environ["DORIS_EXTERNAL_CATALOG"])
    if (not db.endswith("_test") or not os.environ["DORIS_DATABASE"].endswith("_test")
            or not tables or not set(tables) <= {"order_payments", "reviews", "geolocation"}):
        raise ValueError("Alignment is limited to local B/C test CDC sources")
    with (admin(os.environ["MYSQL_HOST"], os.getenv("MYSQL_PORT", "3306"), "root",
                os.environ["MYSQL_ROOT_PASSWORD"]) as mysql, semantic.connect() as doris,
          mysql.cursor(SSCursor) as source, doris.cursor(SSCursor) as lake):
        def position():
            with mysql.cursor() as cursor:
                cursor.execute("SHOW MASTER STATUS")
                return cursor.fetchone()[:2]

        begin = position()
        counts = {}
        for table in sorted(tables):
            spec = TABLES[table]
            fields = ",".join(f"`{field}`" for field in columns(table))
            order = ",".join(spec["key"])
            source.execute(f"SELECT {fields} FROM {db}.{table} ORDER BY {order}")
            lake.execute(f"SELECT {fields} FROM {catalog}.ods.{spec['asset']} ORDER BY {order}")
            counts[table] = compare(source, lake, table)
        if position() != begin:
            raise RuntimeError("Source binlog advanced during comparison. Retry in a quiet window.")
        return {"file": begin[0], "pos": begin[1], "matched": counts}
