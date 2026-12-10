"""Warehouse connection and the meta.load_log bookkeeping"""

from datetime import datetime


# from env AIRFLOW_CONN_DWH_POSTGRES: 
DWH_CONN_ID = 'dwh_postgres'


def get_conn():
    # imported lazily: keeps DAG parsing fast and src importable without Airflow
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    return PostgresHook(postgres_conn_id=DWH_CONN_ID).get_conn()


def log_start(conn, batch_id: str, window_start: datetime, window_end: datetime):
    """Batch enters the log as running; a replay of the same batch bumps attempts"""
    with conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO meta.load_log (batch_id, window_start, window_end, status)
            VALUES (%s, %s, %s, 'running')
            ON CONFLICT (batch_id) DO UPDATE
               SET status = 'running', attempts = meta.load_log.attempts + 1,
                   error = NULL, started_at = now(), finished_at = NULL
            """,
            (batch_id, window_start, window_end),
        )


def log_update(conn, batch_id: str, **fields):
    cols = ', '.join(f'{k} = %s' for k in fields)
    with conn, conn.cursor() as cur:
        cur.execute(f'UPDATE meta.load_log SET {cols} WHERE batch_id = %s',
                    (*fields.values(), batch_id))
