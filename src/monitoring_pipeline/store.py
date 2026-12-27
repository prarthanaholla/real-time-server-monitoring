"""PostgreSQL storage. Connection settings come from the standard PG* variables."""
from contextlib import closing

import psycopg2
from psycopg2.extras import execute_values

COLUMNS = ("server_id", "window_start", "window_end", "avg_cpu", "avg_mem",
           "max_net_in", "max_disk_io", "net_high_readings", "disk_high_readings",
           "cpu_mem_alert", "net_disk_alert")
KEY = ("server_id", "window_start")

UPSERT = (
    f"INSERT INTO window_metrics ({', '.join(COLUMNS)}) VALUES %s "
    f"ON CONFLICT ({', '.join(KEY)}) DO UPDATE SET "
    + ", ".join(f"{c} = EXCLUDED.{c}" for c in COLUMNS if c not in KEY)
    + ", written_at = now()"
)


def connect():
    return psycopg2.connect("")


def save_windows(rows):
    """Insert windows in one transaction, replacing any that already exist."""
    if not rows:
        return
    with closing(connect()) as connection, connection, connection.cursor() as cursor:
        execute_values(cursor, UPSERT, rows, page_size=1000)
