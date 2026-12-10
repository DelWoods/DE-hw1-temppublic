"""
Critical checks of a raw batch (run right after extract, before any transformation)
"""

import logging

logger = logging.getLogger(__name__)

# rule name -> SQL returning the number of violating rows for batch %(b)s
RULES = {
    'messages.raw_text_id not null':
        "SELECT count(*) FROM raw.messages WHERE batch_id = %(b)s AND raw_text_id IS NULL",
    'messages.raw_text_id is integer':
        "SELECT count(*) FROM raw.messages WHERE batch_id = %(b)s AND raw_text_id !~ '^[0-9]+$'",
    'messages.published_at not null':
        "SELECT count(*) FROM raw.messages WHERE batch_id = %(b)s AND published_at IS NULL",
    'labels.label_event_id not null':
        "SELECT count(*) FROM raw.labels WHERE batch_id = %(b)s AND label_event_id IS NULL",
    'labels.label_event_id unique':
        """SELECT count(*) FROM (SELECT label_event_id FROM raw.labels WHERE batch_id = %(b)s
                                 GROUP BY 1 HAVING count(*) > 1) d""",
    'labels.raw_text_id not null':
        "SELECT count(*) FROM raw.labels WHERE batch_id = %(b)s AND payload->>'raw_text_id' IS NULL",
    'labels.op in (SET, REVOKE)':
        "SELECT count(*) FROM raw.labels WHERE batch_id = %(b)s AND coalesce(payload->>'op', '') NOT IN ('SET', 'REVOKE')",
    'labels.is_toxic in (0, 1, null)':
        "SELECT count(*) FROM raw.labels WHERE batch_id = %(b)s AND payload->>'is_toxic' NOT IN ('0', '1')",
    'labels.labeled_at not null':
        "SELECT count(*) FROM raw.labels WHERE batch_id = %(b)s AND payload->>'labeled_at' IS NULL",
}


def check_raw_batch(conn, batch_id: str, api_totals: dict) -> dict:
    """Returns {rule: violations}; raises ValueError listing every broken rule"""
    results, failed = {}, []
    with conn, conn.cursor() as cur:
        # completeness: raw holds exactly what the API reported for the window
        for feed, table in (('messages', 'raw.messages'), ('labels', 'raw.labels')):
            cur.execute(f'SELECT count(*) FROM {table} WHERE batch_id = %s', (batch_id,))
            loaded = cur.fetchone()[0]
            rule = f'{feed}: raw rows == API total ({api_totals[feed]})'
            results[rule] = abs(loaded - api_totals[feed])
        for rule, sql in RULES.items():
            cur.execute(sql, {'b': batch_id})
            results[rule] = cur.fetchone()[0]

    for rule, bad in results.items():
        status = 'OK ' if bad == 0 else 'FAIL'
        logger.info(f'[{status}] {rule}: {bad} violating rows')
        if bad:
            failed.append(f'{rule}: {bad}')

    if failed:
        raise ValueError(f'batch {batch_id}: critical checks failed -> ' + '; '.join(failed))
    return results
