from dataclasses import dataclass
from datetime import datetime, timedelta
import json
from pathlib import Path
from typing import Any
from uuid import uuid4

from sqlalchemy import Connection

from news_futures.dataflows.publications import TEST_SOURCE, utc_now
from news_futures.common.paths import QUOTA_PATH
from news_futures.storage.database import has_table, lock_key, read_archive, schema_name, transaction
from news_futures.storage.publications import Archive, QUEUE_QUERY, revision_order
from news_futures.trading.sizing import load_risk_policy


LANES = ('fresh', 'history')


def _queue_revision(table: str) -> str:
    return f"""
        SELECT candidate.revision FROM {table} candidate
        WHERE candidate.publication::json ->> 'id' = revisions.publication::json ->> 'id'
        ORDER BY (candidate.delivery='running' AND NOT candidate.runtime_done) DESC,
                 {revision_order('candidate')} LIMIT 1
    """


CURRENT_QUEUE = f"{QUEUE_QUERY} AND revisions.revision = ({_queue_revision('revisions')})"
COMPLETED_PUBLICATIONS = f"""
    SELECT DISTINCT ON (publication::json ->> 'id') revision, publication, result, d.ordinal
    FROM runtime_decisions d JOIN revisions USING (revision)
    WHERE runtime_done AND result::json ->> 'status' != 'processing'
    ORDER BY publication::json ->> 'id', {revision_order('revisions')}
"""


def _routed_query() -> str:
    return f"""
        SELECT queue.*, CASE WHEN delivery='running' THEN lane
            WHEN lane='history' OR historical=1 OR publication::json->>'source'='{TEST_SOURCE}'
            OR coalesce((result::json->>'deadline_at')::timestamptz, least(
                (queue.publication::json->>'published_at')::timestamptz + interval '{load_risk_policy().max_news_age_seconds} seconds',
                (queue.publication::json->>'received_at')::timestamptz + timeout_seconds * interval '1 second'
            )) <= now() THEN 'history' ELSE 'fresh' END AS target
        FROM ({CURRENT_QUEUE}) queue CROSS JOIN queue_controls
    """


def _queue_paused(db: Connection) -> bool:
    return bool(db.exec_driver_sql('SELECT EXISTS (SELECT 1 FROM queue_pause)').scalar_one())


def _queue_lanes(db: Connection) -> dict[str, dict[str, Any]]:
    return {row['name']: dict(row) for row in db.exec_driver_sql(f"""
        SELECT name, slots, count(revision) AS unfinished,
            count(revision) FILTER (WHERE delivery='running') AS active
        FROM (SELECT 'fresh' AS name, fresh AS slots FROM queue_controls UNION ALL
              SELECT 'history', history FROM queue_controls) controls
        LEFT JOIN ({_routed_query()}) q ON q.target=name GROUP BY name, slots
    """).mappings()}


def _queue_page(db: Connection, after: int, limit: int) -> list[dict[str, Any]]:
    return [dict(row) for row in db.exec_driver_sql(f"""
        SELECT * FROM ({_routed_query()}) q WHERE ordinal > %s ORDER BY ordinal LIMIT %s
    """, (after, limit)).mappings()]


@dataclass(frozen=True)
class QueueSnapshot:
    paused: bool
    lanes: dict[str, dict[str, Any]]
    stats: dict[str, Any]
    items: list[dict[str, Any]]
    next: int | None


class RevisionQueue:
    def __init__(self, archive: Archive) -> None:
        self._archive = archive

    @staticmethod
    def fresh_waiting(db: Connection, schema: str) -> bool:
        return bool(db.exec_driver_sql(f"""
            SELECT EXISTS (SELECT 1 FROM {schema}.revisions AS revisions LEFT JOIN {schema}.runtime_decisions USING (revision)
                CROSS JOIN {schema}.queue_controls
                WHERE lane='fresh' AND quota_version IS NOT NULL AND NOT runtime_done AND status!='removed'
                AND revisions.revision = ({_queue_revision(f'{schema}.revisions')})
                AND coalesce((result::json->>'deadline_at')::timestamptz,
                             (publication::json->>'received_at')::timestamptz + timeout_seconds * interval '1 second') > now()
                AND fresh>0 AND NOT EXISTS (SELECT 1 FROM {schema}.queue_pause))
        """).scalar_one())

    @staticmethod
    def mark_quota_wait(db: Connection, schema: str, revision: str, version: int | None) -> None:
        db.exec_driver_sql(f'UPDATE {schema}.revisions SET quota_version=%s WHERE revision=%s', (version, revision))

    def pending_revisions(self, after: int = 0, limit: int = 51) -> list[dict[str, Any]]:
        return _queue_page(self._archive.db, after, limit)

    def reserve(self) -> list[tuple[str, str, str]]:
        db = self._archive.db
        messages = []
        with transaction(db):
            self._archive.lock_writes()
            if _queue_paused(db):
                return []
            for lane in LANES:
                slots = db.exec_driver_sql(f'SELECT {lane} FROM queue_controls').scalar_one()
                for revision, in db.exec_driver_sql("""
                    SELECT revision FROM revisions WHERE NOT runtime_done AND delivery='running' AND lane=%s
                """, (lane,)).all():
                    if db.exec_driver_sql('SELECT pg_try_advisory_xact_lock(%s)', (lock_key(self._archive.path, revision),)).scalar_one():
                        db.exec_driver_sql("UPDATE revisions SET delivery='ready', available_at=now() WHERE revision=%s", (revision,))
                occupied = db.exec_driver_sql(f"""
                    SELECT count(*) FROM ({CURRENT_QUEUE}) queue WHERE lane=%s
                        AND (delivery='running' OR (delivery='sent' AND available_at>now()))
                """, (lane,)).scalar_one()
                if slots <= occupied:
                    continue
                rows = db.exec_driver_sql(f"""
                    SELECT revision FROM ({_routed_query()}) q WHERE target=%s AND delivery!='running' AND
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

    def claim(self, revision: str, lane: str, token: str, run_id: str, mode: str) -> dict[str, Any] | None:
        db = self._archive.db
        db.exec_driver_sql('SELECT pg_advisory_lock_shared(%s)', (lock_key(self._archive.path, 'active-deliveries'),))
        with transaction(db):
            self._archive.lock_writes()
            if db.exec_driver_sql('SELECT pg_try_advisory_xact_lock(%s)', (lock_key(self._archive.path, run_id),)).scalar_one():
                return None
            row = db.exec_driver_sql(f'SELECT * FROM ({_routed_query()}) q WHERE revision=%s AND delivery_token=%s',
                                     (revision, token)).mappings().first()
            if not row or row['delivery'] != 'sent':
                return None
            slots = _queue_lanes(db)[lane]
            if _queue_paused(db) or row['target'] != lane or slots['active'] >= slots['slots']:
                db.exec_driver_sql("UPDATE revisions SET delivery='ready', available_at=now() WHERE revision=%s", (revision,))
                return None
            db.exec_driver_sql("UPDATE revisions SET delivery='running' WHERE revision=%s", (revision,))
            return self._claim_result(dict(row), mode)

    def defer(self, revision: str, until: datetime, lane: str, state: str, version: int | None = None) -> None:
        self._archive.db.exec_driver_sql("""
            UPDATE revisions SET delivery=%s, lane=%s, available_at=%s, quota_version=%s WHERE revision=%s
        """, (state, lane, until, version, revision))

    def record_failure(self, result: dict[str, Any], transient: bool) -> None:
        db = self._archive.db
        with transaction(db):
            attempts = db.exec_driver_sql("""
                UPDATE revisions SET attempts=attempts+1 WHERE revision=%s RETURNING attempts
            """, (result['revision'],)).scalar_one()
            result['at'] = utc_now().isoformat()
            if not transient or attempts >= 3:
                self._archive.write_result(result)
                return
            result['status'] = 'processing'
            db.exec_driver_sql('UPDATE runtime_decisions SET result=%s WHERE revision=%s',
                               (json.dumps(result), result['revision']))
            db.exec_driver_sql("UPDATE revisions SET delivery='ready', available_at=now()+%s WHERE revision=%s",
                               (timedelta(seconds=2 ** attempts), result['revision']))

    def manual_retry(self, revision: str) -> bool:
        with transaction(self._archive.db):
            self._archive.lock_writes()
            row = self._archive.db.exec_driver_sql(f"""
                SELECT result FROM runtime_decisions JOIN revisions USING (revision)
                WHERE revision=%s AND runtime_done AND result::json->>'status'='failed'
                  AND revisions.revision = ({_queue_revision('revisions')}) FOR UPDATE
            """, (revision,)).scalar()
            if not row:
                return False
            result = json.loads(row)
            result['status'] = 'processing'
            self._archive.db.exec_driver_sql('UPDATE runtime_decisions SET result=%s WHERE revision=%s', (json.dumps(result), revision))
            self._archive.db.exec_driver_sql("""
                UPDATE revisions SET runtime_done=false, attempts=0, delivery='ready', delivery_token=%s,
                    available_at=now(), quota_version=NULL WHERE revision=%s
            """, (uuid4().hex, revision))
            return True

    def _claim_result(self, row: dict[str, Any], mode: str) -> dict[str, Any]:
        publication = json.loads(row['publication'])
        result = json.loads(row['result']) if row['result'] else {
            'revision': row['revision'], 'mode': mode, 'publication_id': publication['id'],
            'inputs_saved': False,
        }
        result.update(status='processing', at=utc_now().isoformat())
        self._archive.write_result(result)
        return row | {'publication': publication, 'result': result}

    def set_paused(self, paused: bool) -> None:
        with transaction(self._archive.db):
            self._archive.lock_writes()
            if paused:
                self._archive.db.exec_driver_sql('INSERT INTO queue_pause VALUES (1) ON CONFLICT DO NOTHING')
            else:
                self._archive.db.exec_driver_sql('DELETE FROM queue_pause WHERE id = 1')

    def cancel(self, revision: str) -> bool:
        with transaction(self._archive.db):
            self._archive.lock_writes()
            return self._archive.db.exec_driver_sql(f"""
                UPDATE revisions SET status = 'removed' WHERE revision IN (
                    SELECT revision FROM ({CURRENT_QUEUE}) AS queue WHERE revision = %s
                    AND delivery != 'running')
                RETURNING revision
            """, (revision,)).first() is not None

    @staticmethod
    def prepare_archive(path: Path) -> bool:
        with read_archive(path) as db:
            if not has_table(db, 'revisions'):
                return False
            ready = has_table(db, 'queue_pause') and has_table(db, 'queue_controls')
        if not ready:
            with Archive(path) as archive:
                archive.initialize_runtime()
        return True

    @classmethod
    def snapshot(cls, path: Path, before: int | None = None) -> QueueSnapshot:
        if not cls.prepare_archive(path):
            return QueueSnapshot(False, {name: {'slots': 1, 'active': 0, 'unfinished': 0} for name in LANES},
                                 dict(waiting=0, claimed=0, completed=0, context=0, failed=0), [], None)
        with read_archive(path) as db:
            paused = _queue_paused(db)
            lanes = _queue_lanes(db)
            rows = db.exec_driver_sql(f"""
                SELECT q.*
                FROM ({_routed_query()}) q
                WHERE %s::bigint IS NULL OR ((q.publication::json ->> 'published_at')::timestamptz, q.ordinal) < (
                    SELECT (publication::json ->> 'published_at')::timestamptz, ordinal FROM revisions WHERE ordinal = %s
                )
                ORDER BY (q.publication::json ->> 'published_at')::timestamptz DESC, q.ordinal DESC LIMIT 51
            """, (before, before)).mappings().all()
            stats = dict(db.exec_driver_sql(f"""
                SELECT count(*) FILTER (WHERE delivery!='running') AS waiting,
                       count(*) FILTER (WHERE delivery='running') AS claimed
                FROM ({CURRENT_QUEUE}) AS queue
            """).mappings().one())
            stats.update(db.exec_driver_sql(f"""
                SELECT count(*) FILTER (WHERE result::json ->> 'status' != 'failed') AS completed,
                       count(*) FILTER (WHERE result::json ->> 'status' = 'context_only') AS context,
                       count(*) FILTER (WHERE result::json ->> 'status' = 'failed') AS failed
                FROM ({COMPLETED_PUBLICATIONS}) AS completed
                WHERE (result::json ->> 'at')::timestamptz >= now() - interval '24 hours'
            """).mappings().one())
        items = [dict(row) | {'publication': json.loads(row['publication']),
                              'result': json.loads(row['result']) if row['result'] else {}}
                 for row in rows[:50]]
        return QueueSnapshot(paused, lanes, stats, items, rows[49]['ordinal'] if len(rows) > 50 else None)

    def set_slots(self, lane: str, slots: int) -> None:
        if lane not in LANES:
            raise ValueError('invalid_lane')
        with self._archive.transaction():
            self._archive.lock_writes()
            self._archive.db.exec_driver_sql(f'UPDATE queue_controls SET {lane}=%s', (slots,))

    def release_unpublished(self, tokens: list[str]) -> None:
        self._archive.db.exec_driver_sql("""
            UPDATE revisions SET delivery='ready', available_at=now()
            WHERE delivery='sent' AND delivery_token=ANY(%s)
        """, (tokens,))

    def set_timeout(self, seconds: int) -> None:
        self._archive.db.exec_driver_sql('UPDATE queue_controls SET timeout_seconds=%s WHERE timeout_seconds!=%s',
                                         (seconds, seconds))

    def record_controls(self, run_id: str, controls: dict[str, Any]) -> None:
        self._archive.db.exec_driver_sql('UPDATE queue_controls SET applied=%s::jsonb',
                                         (json.dumps(dict(run_id=run_id, controls=controls)),))

    def applied_controls(self, run_id: str) -> dict[str, Any] | None:
        applied = self._archive.db.exec_driver_sql('SELECT applied FROM queue_controls').scalar_one()
        return applied['controls'] if applied and applied['run_id'] == run_id else None

    def has_dispatchable_work(self) -> bool:
        db = self._archive.db
        remaining = db.exec_driver_sql(f"""
            SELECT EXISTS (SELECT 1 FROM ({_routed_query()}) q CROSS JOIN queue_controls
                WHERE delivery='running' OR ((CASE target WHEN 'fresh' THEN fresh ELSE history END)>0
                    AND (delivery='sent' OR available_at<=now())))
        """).scalar_one()
        return bool(remaining) and not _queue_paused(db)

    def has_failures_since(self, started_at: datetime) -> bool:
        return bool(self._archive.db.exec_driver_sql("""
            SELECT 1 FROM runtime_decisions JOIN revisions USING (revision)
            WHERE runtime_done AND result::json->>'status'='failed'
              AND publication::json->>'source'!='manual:test' AND (result::json->>'at')::timestamptz >= %s
            LIMIT 1
        """, (started_at,)).scalar())
