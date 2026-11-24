from datetime import datetime, timedelta
import json
from typing import Any
from uuid import uuid4

from sqlalchemy import Connection

from news_futures.dataflows.publications import TEST_SOURCE, utc_now
from news_futures.llm_clients.quota import QUOTA_PATH
from news_futures.storage.database import lock_key, schema_name, transaction
from news_futures.storage.publications import Archive, QUEUE_QUERY, queue_paused
from news_futures.trading.sizing import MAX_NEWS_AGE


LANES = ('fresh', 'history')
ROUTED = f"""
    SELECT queue.*, CASE WHEN delivery='running' THEN lane
        WHEN lane='history' OR historical=1 OR publication::json->>'source'='{TEST_SOURCE}'
        OR coalesce((result::json->>'deadline_at')::timestamptz, least(
            (queue.publication::json->>'published_at')::timestamptz + interval '{MAX_NEWS_AGE.total_seconds()} seconds',
            (queue.publication::json->>'received_at')::timestamptz + timeout_seconds * interval '1 second'
        )) <= now() THEN 'history' ELSE 'fresh' END AS target
    FROM ({QUEUE_QUERY}) queue CROSS JOIN queue_controls
"""


def queue_lanes(db: Connection) -> dict[str, dict[str, Any]]:
    return {row['name']: dict(row) for row in db.exec_driver_sql(f"""
        SELECT name, slots, count(revision) AS unfinished,
            count(revision) FILTER (WHERE delivery='running') AS active
        FROM (SELECT 'fresh' AS name, fresh AS slots FROM queue_controls UNION ALL
              SELECT 'history', history FROM queue_controls) controls
        LEFT JOIN ({ROUTED}) q ON q.target=name GROUP BY name, slots
    """).mappings()}


def reserve_deliveries(archive: Archive) -> list[tuple[str, str, str]]:
    db = archive.db
    messages = []
    with transaction(db):
        archive.lock_writes()
        if queue_paused(db):
            return []
        for lane in LANES:
            slots = db.exec_driver_sql(f'SELECT {lane} FROM queue_controls').scalar_one()
            for revision, in db.exec_driver_sql("""
                SELECT revision FROM revisions WHERE NOT runtime_done AND delivery='running' AND lane=%s
            """, (lane,)).all():
                if db.exec_driver_sql('SELECT pg_try_advisory_xact_lock(%s)', (lock_key(archive.path, revision),)).scalar_one():
                    db.exec_driver_sql("UPDATE revisions SET delivery='ready', available_at=now() WHERE revision=%s", (revision,))
            occupied = db.exec_driver_sql("""
                SELECT count(*) FROM revisions WHERE lane=%s AND NOT runtime_done AND status!='removed'
                    AND (delivery='running' OR (delivery='sent' AND available_at>now()))
            """, (lane,)).scalar_one()
            if slots <= occupied:
                continue
            rows = db.exec_driver_sql(f"""
                SELECT revision FROM ({ROUTED}) q WHERE target=%s AND delivery!='running' AND
                    (available_at<=now() OR (delivery='quota' AND quota_version <
                      (SELECT version FROM {schema_name(QUOTA_PATH)}.quota_limits)))
                ORDER BY (delivery='quota') DESC, ordinal LIMIT %s
            """, (lane, slots - occupied)).all()
            for revision, in rows:
                token = uuid4().hex
                db.exec_driver_sql("""
                    UPDATE revisions SET delivery='sent', lane=%s, delivery_token=%s,
                        available_at=now()+interval '30 seconds' WHERE revision=%s
                """, (lane, token, revision))
                messages.append((revision, lane, token))
    return messages


def claim_delivery(archive: Archive, revision: str, lane: str, token: str, run_id: str, mode: str) -> dict[str, Any] | None:
    db = archive.db
    db.exec_driver_sql('SELECT pg_advisory_lock_shared(%s)', (lock_key(archive.path, 'active-deliveries'),))
    with transaction(db):
        archive.lock_writes()
        if db.exec_driver_sql('SELECT pg_try_advisory_xact_lock(%s)', (lock_key(archive.path, run_id),)).scalar_one():
            return None
        row = db.exec_driver_sql(f'SELECT * FROM ({ROUTED}) q WHERE revision=%s AND delivery_token=%s',
                                 (revision, token)).mappings().first()
        if not row or row['delivery'] != 'sent':
            return None
        slots = queue_lanes(db)[lane]
        if queue_paused(db) or row['target'] != lane or slots['active'] >= slots['slots']:
            db.exec_driver_sql("UPDATE revisions SET delivery='ready', available_at=now() WHERE revision=%s", (revision,))
            return None
        db.exec_driver_sql("UPDATE revisions SET delivery='running' WHERE revision=%s", (revision,))
        return archive.claim(dict(row), mode)


def defer(archive: Archive, revision: str, until: datetime, lane: str, state: str, version: int | None = None) -> None:
    archive.db.exec_driver_sql("""
        UPDATE revisions SET delivery=%s, lane=%s, available_at=%s, quota_version=%s WHERE revision=%s
    """, (state, lane, until, version, revision))


def record_failure(archive: Archive, result: dict[str, Any], transient: bool) -> None:
    db = archive.db
    with transaction(db):
        attempts = db.exec_driver_sql("""
            UPDATE revisions SET attempts=attempts+1 WHERE revision=%s RETURNING attempts
        """, (result['revision'],)).scalar_one()
        result['at'] = utc_now().isoformat()
        if not transient or attempts >= 3:
            archive.write_result(result)
            return
        result['status'] = 'processing'
        db.exec_driver_sql('UPDATE runtime_decisions SET result=%s WHERE revision=%s',
                           (json.dumps(result), result['revision']))
        db.exec_driver_sql("UPDATE revisions SET delivery='ready', available_at=now()+%s WHERE revision=%s",
                           (timedelta(seconds=2 ** attempts), result['revision']))


def manual_retry(archive: Archive, revision: str) -> bool:
    with transaction(archive.db):
        archive.lock_writes()
        row = archive.db.exec_driver_sql("""
            SELECT result FROM runtime_decisions JOIN revisions USING (revision)
            WHERE revision=%s AND runtime_done AND result::json->>'status'='failed' FOR UPDATE
        """, (revision,)).scalar()
        if not row:
            return False
        result = json.loads(row)
        result['status'] = 'processing'
        archive.db.exec_driver_sql('UPDATE runtime_decisions SET result=%s WHERE revision=%s', (json.dumps(result), revision))
        archive.db.exec_driver_sql("""
            UPDATE revisions SET runtime_done=false, attempts=0, delivery='ready', delivery_token=%s,
                available_at=now(), quota_version=NULL WHERE revision=%s
        """, (uuid4().hex, revision))
        return True
