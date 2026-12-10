"""Extract: source API window -> raw layer (idempotent per batch)"""

import hashlib
import json
import logging
from datetime import datetime

import requests
from psycopg2.extras import execute_values
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)

# feed -> (raw table, business key column copied out of the payload)
FEEDS = {
    'messages': ('raw.messages', 'raw_text_id'),
    'labels': ('raw.labels', 'label_event_id'),
}


def _session() -> requests.Session:
    retry = Retry(total=5, backoff_factor=1, status_forcelist=(500, 502, 503, 504),
                  allowed_methods=('GET',))
    s = requests.Session()
    s.mount('http://', HTTPAdapter(max_retries=retry))
    return s


def fetch_feed(api_url: str, feed: str, window_start: datetime, window_end: datetime,
               page_size: int = 1000) -> list[dict]:
    """All records of the feed with window_start <= published_at < window_end, page by page"""
    params = {
        # the source works in naive UTC timestamps:
        'published_from': window_start.strftime('%Y-%m-%dT%H:%M:%S'),
        'published_to': window_end.strftime('%Y-%m-%dT%H:%M:%S'),
        'limit': page_size,
    }
    items, offset, total = [], 0, None
    with _session() as s:
        while True:
            r = s.get(f'{api_url}/{feed}', params={**params, 'offset': offset}, timeout=30)
            r.raise_for_status()
            data = r.json()
            total = data['total']
            items.extend(data['items'])
            offset += len(data['items'])
            if not data['items'] or offset >= total:
                break

    if len(items) != total:
        raise RuntimeError(f'{feed}: got {len(items)} records, API reported {total}')
    logger.info(f'{feed}: {total} records for [{params["published_from"]}, {params["published_to"]})')
    return items


def row_hash(item: dict) -> str:
    return hashlib.md5(json.dumps(item, sort_keys=True, ensure_ascii=False).encode('utf-8')).hexdigest()


def load_raw(conn, feed: str, batch_id: str, items: list[dict]) -> int:
    """Replace the batch in raw: DELETE batch + INSERT in one transaction => replay never duplicates"""
    table, key = FEEDS[feed]
    rows = [
        (batch_id, item.get(key), item.get('published_at'),
         json.dumps(item, ensure_ascii=False), row_hash(item))
        for item in items
    ]
    with conn, conn.cursor() as cur:
        cur.execute(f'DELETE FROM {table} WHERE batch_id = %s', (batch_id,))
        replaced = cur.rowcount
        execute_values(
            cur,
            f'INSERT INTO {table} (batch_id, {key}, published_at, payload, row_hash) VALUES %s',
            rows, page_size=1000,
        )
    logger.info(f'{table}: batch {batch_id} -> {len(rows)} rows (replaced {replaced} old rows)')
    return len(rows)
