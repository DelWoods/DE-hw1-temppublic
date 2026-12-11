
import logging
from datetime import datetime, timedelta, timezone

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.timetables.events import EventsTimetable

from src import checks, db, extract


logger = logging.getLogger(__name__)

DBT_BIN = '/home/airflow/dbt_venv/bin/dbt'
DBT_DIR = '/opt/airflow/dbt'
DBT_VARS = """--vars '{"batch_id": "{{ ds }}"}'"""
# a test runs in the step where all its parents are built 
# (ods tests with ods, SCD2 tests after the snapshot)
DBT_TESTS = '--indirect-selection buildable'

# Days on which the source published data. 
# In production this would be "@daily";
# a fixed list keeps catchup to exactly the three demo days of the committed sample.
SOURCE_DAYS = EventsTimetable(
    event_dates=[pendulum.datetime(2026, 12, d, tz='UTC') for d in (1, 2, 3)],
    restrict_to_events=False,     # manual runs for other days (e.g. the bad day 2026-12-04) are allowed
    description='source days 2026-12-01..03',
)


def batch_window(context) -> tuple[str, datetime, datetime]:
    """batch_id = logical date; window = that UTC day as naive datetimes (the source is naive UTC)"""
    day = context['logical_date'].in_timezone('UTC')
    start = datetime(day.year, day.month, day.day)
    return start.date().isoformat(), start, start + timedelta(days=1)


def mark_failed(context):
    """on_failure_callback: the progress table shows which batch failed and why"""
    batch_id, _, _ = batch_window(context)
    conn = db.get_conn()
    try:
        db.log_update(conn, batch_id, status='failed', finished_at=datetime.now(timezone.utc),
                      error=f"{context['task_instance'].task_id}: {context.get('exception')}"[:1000])
    finally:
        conn.close()


@dag(
    dag_id='toxicity_moderation',
    description='messages + moderation labels: API -> raw -> ods (dbt) -> dds SCD2 (dbt snapshot)',
    schedule=SOURCE_DAYS,
    start_date=pendulum.datetime(2026, 12, 1, tz='UTC'),
    catchup=True,
    max_active_runs=1,            # batches are applied in order: labels depend on earlier state
    default_args={
        'owner': 'hw2',
        'retries': 2,
        'retry_delay': timedelta(seconds=30),
        'on_failure_callback': mark_failed,
    },
    tags=['hw2', 'incremental', 'dbt', 'scd2'],
    doc_md=__doc__,
)
def toxicity_moderation():

    def _extract(feed: str, **context) -> int:
        batch_id, start, end = batch_window(context)
        conn = db.get_conn()
        try:
            if feed == 'messages':           # first task of the run opens the batch in the log
                db.log_start(conn, batch_id, start, end)
            items = extract.fetch_feed(Variable.get('source_api_url'), feed, start, end)
            extract.load_raw(conn, feed, batch_id, items)
            db.log_update(conn, batch_id, **{f'api_{feed}': len(items)})
        finally:
            conn.close()
        return len(items)

    @task
    def extract_messages(**context) -> int:
        return _extract('messages', **context)

    @task
    def extract_labels(**context) -> int:
        return _extract('labels', **context)

    @task(retries=0)
    def check_raw(api_messages: int, api_labels: int, **context) -> dict:
        batch_id, _, _ = batch_window(context)
        conn = db.get_conn()
        try:
            return checks.check_raw_batch(conn, batch_id, {'messages': api_messages, 'labels': api_labels})
        except ValueError as e:
            # bad data will not fix itself on retry -> fail immediately
            raise AirflowFailException(str(e)) from e
        finally:
            conn.close()

    dbt_build_ods = BashOperator(
        task_id='dbt_build_ods',
        # stg views + ods incremental models + their tests (a failed test fails the task)
        bash_command=f'{DBT_BIN} build --select path:models/staging path:models/intermediate path:models/ods {DBT_TESTS} {DBT_VARS}',
        cwd=DBT_DIR,
        retries=0,
    )

    dbt_snapshot = BashOperator(
        task_id='dbt_snapshot',
        bash_command=f'{DBT_BIN} snapshot {DBT_VARS}',
        cwd=DBT_DIR,
    )

    dbt_build_dds = BashOperator(
        task_id='dbt_build_dds',
        # dds view over the snapshot + SCD2 integrity tests
        bash_command=f'{DBT_BIN} build --select path:models/dds {DBT_TESTS} {DBT_VARS}',
        cwd=DBT_DIR,
        retries=0,
    )

    @task
    def finalize_load_log(**context) -> dict:
        batch_id, _, _ = batch_window(context)
        conn = db.get_conn()
        try:
            with conn, conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT (SELECT count(*) FROM raw.messages WHERE batch_id = %(b)s),
                           (SELECT count(*) FROM raw.labels   WHERE batch_id = %(b)s),
                           (SELECT count(*) FROM ods.quarantine WHERE batch_id = %(b)s),
                           (SELECT count(*) FROM ods.messages),
                           (SELECT count(*) FROM ods.message_labels),
                           (SELECT count(*) FROM snapshots.message_labels_scd2)
                    """,
                    {'b': batch_id},
                )
                names = ['raw_messages', 'raw_labels', 'quarantined',
                         'ods_messages_total', 'ods_labels_total', 'scd2_versions_total']
                stats = dict(zip(names, cur.fetchone()))
            db.log_update(conn, batch_id, status='success', finished_at=datetime.now(timezone.utc), **stats)
        finally:
            conn.close()
        for k, v in stats.items():
            logger.info(f'batch {batch_id}: {k} = {v}')
        return stats

    n_messages = extract_messages()
    n_labels = extract_labels()
    n_messages >> n_labels      # one linear chain: messages are loaded first

    check_raw(n_messages, n_labels) >> dbt_build_ods >> dbt_snapshot >> dbt_build_dds >> finalize_load_log()


toxicity_moderation()
