"""
Moderation source API
"""

import logging
import os
import sys
from datetime import datetime

import pandas as pd
from fastapi import FastAPI, HTTPException, Query

logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                    format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

DATA_DIR = os.getenv('FEEDS_DIR', '/app/sample_data')
MAX_PAGE_SIZE = int(os.getenv('MAX_PAGE_SIZE', '5000'))

app = FastAPI(title='Toxicity moderation source API', version='2.0.0')


def load_feed(name: str) -> pd.DataFrame:
    path = os.path.join(DATA_DIR, name)
    # keep everything as text, empty cells stay empty strings:
    df = pd.read_csv(path, dtype=str, keep_default_na=False, encoding='utf-8')
    df['_published'] = pd.to_datetime(df['published_at'])
    logger.info(f'{name}: {len(df)} rows')
    return df


FEEDS = {
    'messages': load_feed('messages_feed.csv'),
    'labels': load_feed('labels_feed.csv'),
}


def page(feed: str, published_from: datetime, published_to: datetime, offset: int, limit: int) -> dict:
    if limit > MAX_PAGE_SIZE:
        raise HTTPException(status_code=400, detail=f'limit must be <= {MAX_PAGE_SIZE}')
    if published_from >= published_to:
        raise HTTPException(status_code=400, detail='published_from must be < published_to')

    # feeds hold naive UTC timestamps: drop the offset if the client sent one
    published_from, published_to = published_from.replace(tzinfo=None), published_to.replace(tzinfo=None)
    df = FEEDS[feed]
    window = df[(df['_published'] >= published_from) & (df['_published'] < published_to)]
    chunk = window.iloc[offset: offset + limit].drop(columns='_published')
    items = [{k: (v if v != '' else None) for k, v in rec.items()} for rec in chunk.to_dict('records')]
    return {'total': int(len(window)), 'offset': offset, 'limit': limit, 'items': items}


@app.get('/health')
def health():
    return {'status': 'ok', **{k: int(len(v)) for k, v in FEEDS.items()}}


@app.get('/messages')
def messages(published_from: datetime, published_to: datetime,
             offset: int = Query(0, ge=0), limit: int = Query(1000, ge=1)):
    return page('messages', published_from, published_to, offset, limit)


@app.get('/labels')
def labels(published_from: datetime, published_to: datetime,
           offset: int = Query(0, ge=0), limit: int = Query(1000, ge=1)):
    return page('labels', published_from, published_to, offset, limit)
