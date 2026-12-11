"""
Feed generator. Turns the HW1 sample (data/sample_dump_features.csv, 5000 messages) into two
source feeds that change over time, so the pipeline has something to load
incrementally:

* messages_feed.csv - append-only messages (a posted text never changes)
* labels_feed.csv   - moderation label events (SET / REVOKE), revised over time

Deterministic (fixed seed), stdlib only:
python hw_2/sample_data/make_feeds.py
"""

import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

SEED = 42
HERE = Path(__file__).resolve().parent
SRC = HERE.parent.parent / 'data' / 'sample_dump_features.csv'

DAYS = [datetime(2026, 12, d) for d in (1, 2, 3, 4)]
MODERATORS = [f'mod_{i:02d}' for i in range(1, 6)]
TOX_TYPES_TOXIC = ['INSULT', 'THREAT', 'INAPPROPRIATE', 'INSULT,THREAT']
TOX_TYPES_OK = ['NORMAL', 'SENSITIVE']

MESSAGE_COLS = [
    'raw_text_id', 'dataset_id', 'source_platform', 'is_verified', 'text_raw',
    'count_spp', 'count_rpp', 'count_profanity',
    'has_emoji', 'has_emoticon', 'has_capslock', 'is_all_lower',
    'is_bad_word_incl', 'has_url', 'has_number', 'has_mention', 'has_hashtag',
    'published_at',
]
LABEL_COLS = [
    'label_event_id', 'raw_text_id', 'op', 'is_toxic', 'toxicity_type',
    'moderator', 'labeled_at', 'published_at',
]

rng = random.Random(SEED)


def ts(dt: datetime) -> str:
    return dt.strftime('%Y-%m-%d %H:%M:%S')


def random_moment(day: datetime, start_h: int = 0, end_h: int = 20) -> datetime:
    return day + timedelta(seconds=rng.randint(start_h * 3600, end_h * 3600 - 1))


def is_labelled(row: dict) -> bool:
    return row['is_toxic'] != '' or row['toxicity_type'] != ''


def label_value(is_toxic: str) -> str:
    """csv keeps 1.0/0.0 floats, the feed publishes clean 0/1"""
    return '' if is_toxic == '' else str(int(float(is_toxic)))


def main():
    with open(SRC, encoding='utf-8', newline='') as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == 5000, len(rows)

    messages, labels = [], []
    first_label = {}          # raw_text_id -> its initial label event (dict)

    def add_message(row: dict, published: datetime):
        msg = {c: row.get(c, '') for c in MESSAGE_COLS}
        msg['published_at'] = ts(published)
        messages.append(msg)
        return msg

    def add_label(raw_text_id, op, is_toxic, tox_type, labeled: datetime, published: datetime):
        ev = {
            'raw_text_id': raw_text_id, 'op': op, 'is_toxic': is_toxic,
            'toxicity_type': tox_type, 'moderator': rng.choice(MODERATORS),
            'labeled_at': ts(labeled), 'published_at': ts(published),
        }
        labels.append(ev)
        return ev

    # --- regular flow: messages + initial labels, 2000/2000/1000 per day ---
    slices = [(DAYS[0], rows[:2000]), (DAYS[1], rows[2000:4000]), (DAYS[2], rows[4000:])]
    for day, chunk in slices:
        for row in chunk:
            published = random_moment(day)
            add_message(row, published)
            if is_labelled(row):
                labeled = published + timedelta(minutes=rng.randint(1, 60))
                ev = add_label(row['raw_text_id'], 'SET', label_value(row['is_toxic']),
                               row['toxicity_type'], labeled,
                               labeled + timedelta(minutes=rng.randint(0, 30)))
                first_label[row['raw_text_id']] = ev

    day1_labelled = [r['raw_text_id'] for r in rows[:2000] if r['raw_text_id'] in first_label]
    day12_labelled = [r['raw_text_id'] for r in rows[:4000] if r['raw_text_id'] in first_label]

    # --- day 2: 20 re-sent duplicates of day-1 messages (same content) ---
    for row in rng.sample(rows[:2000], 20):
        add_message(row, random_moment(DAYS[1]))

    # --- day 2: 100 relabels of day-1 messages (moderator changes the decision) ---
    relabelled = rng.sample(day1_labelled, 100)
    for rid in relabelled:
        old = first_label[rid]
        new_toxic = '0' if old['is_toxic'] == '1' else '1'
        new_type = rng.choice(TOX_TYPES_TOXIC if new_toxic == '1' else TOX_TYPES_OK)
        labeled = random_moment(DAYS[1], 1, 20)
        add_label(rid, 'SET', new_toxic, new_type, labeled, labeled + timedelta(minutes=rng.randint(0, 30)))

    # --- day 3: soft-bad messages -> quarantine ---
    day3_msgs = [m for m in messages if m['published_at'].startswith('2026-12-03')]
    bad_pick = rng.sample(day3_msgs, 8)
    for m in bad_pick[:5]:
        m['text_raw'] = '   '          # empty after trim
    for m in bad_pick[5:]:
        m['count_spp'] = '-1'          # counters cannot be negative

    # --- day 3: 20 revokes (label withdrawn), never the relabelled ones ---
    revoked = rng.sample([r for r in day12_labelled if r not in set(relabelled)], 20)
    for rid in revoked:
        labeled = random_moment(DAYS[2], 1, 20)
        add_label(rid, 'REVOKE', '', '', labeled, labeled + timedelta(minutes=rng.randint(0, 30)))

    # --- day 3: 10 late events: labeled on day 1 (late evening, after the initial label),
    #            published only on day 3, older than the day-2 relabel -> must be ignored ---
    for rid in rng.sample(relabelled, 10):
        old = first_label[rid]
        labeled = DAYS[0] + timedelta(hours=23, minutes=rng.randint(0, 59))
        add_label(rid, 'SET', old['is_toxic'], 'LATE_' + (old['toxicity_type'] or 'NA'),
                  labeled, random_moment(DAYS[2]))

    # --- day 3: 3 orphan labels (message never published) -> quarantine ---
    for i in range(3):
        labeled = random_moment(DAYS[2])
        add_label(str(9_000_001 + i), 'SET', '1', 'INSULT', labeled, labeled + timedelta(minutes=5))

    # --- day 4: bad day for the failure demo ---
    for row in rows[:2]:
        m = add_message(row, random_moment(DAYS[3]))
        m['raw_text_id'] = ''          # null business key
    for rid in day1_labelled[:2]:
        labeled = random_moment(DAYS[3])
        add_label(rid, 'SET', '7', 'INSULT', labeled, labeled + timedelta(minutes=5))   # is_toxic out of range

    # stable order + surrogate event id
    messages.sort(key=lambda m: m['published_at'])
    labels.sort(key=lambda e: (e['published_at'], e['labeled_at']))
    for i, ev in enumerate(labels, start=1):
        ev['label_event_id'] = str(i)

    for name, cols, data in (('messages_feed.csv', MESSAGE_COLS, messages),
                             ('labels_feed.csv', LABEL_COLS, labels)):
        with open(HERE / name, 'w', encoding='utf-8', newline='') as f:
            w = csv.DictWriter(f, fieldnames=cols)
            w.writeheader()
            w.writerows(data)
        print(f'{name}: {len(data)} rows')

    for day in DAYS:
        d = ts(day)[:10]
        print(d, 'messages', sum(m['published_at'].startswith(d) for m in messages),
              'labels', sum(e['published_at'].startswith(d) for e in labels))


if __name__ == '__main__':
    main()
