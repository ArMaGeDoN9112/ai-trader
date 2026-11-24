from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import json
from math import isfinite
from pathlib import Path
from threading import Event
from typing import cast

import httpx
from sqlalchemy import Connection

from news_futures.common.paths import QUOTA_PATH
from news_futures.storage.delivery import RevisionQueue
from news_futures.storage.database import connect, has_table, initialize, lock_writes, schema_name, transaction


DEFAULT_LIMITS = {'minute_limit': 20, 'history_minute': 10, 'fresh_day': 400, 'history_day': 600}


class QuotaWait(BaseException):
    def __init__(self, until: datetime, version: int, daily: bool):
        self.until = until
        self.version = version
        self.daily = daily


def request_counts(path: Path = QUOTA_PATH) -> dict[str, int]:
    quota = OpenRouterQuota(path, Event())
    with connect(quota.path) as db:
        return dict(db.exec_driver_sql("""
            SELECT minute_limit, history_minute, fresh_day, history_day, usage.*,
                   greatest(0, fresh_used - fresh_day) AS borrowed
            FROM quota_limits CROSS JOIN LATERAL (
                SELECT count(*) FILTER (WHERE sent_at > now() - interval '1 minute') AS minute,
                       count(*) FILTER (WHERE sent_at >= date_trunc('day', now(), 'UTC')) AS day,
                       count(*) FILTER (WHERE lane='history' AND sent_at > now() - interval '1 minute') AS history_minute_used,
                       count(*) FILTER (WHERE lane='fresh' AND sent_at >= date_trunc('day', now(), 'UTC')) AS fresh_used,
                       count(*) FILTER (WHERE lane='history' AND sent_at >= date_trunc('day', now(), 'UTC')) AS history_used
                FROM requests
            ) usage
        """).mappings().one())


def _reservation_time(db: Connection) -> datetime:
    return cast(datetime, db.exec_driver_sql('SELECT clock_timestamp()').scalar_one())


def _retry_delay(retry: str, reset: str | None, now: datetime) -> float:
    if retry.isascii() and retry.isdigit():
        delay = float(retry)
        if not isfinite(delay):
            raise httpx.RemoteProtocolError('Invalid Retry-After header')
    else:
        try:
            retry_at = parsedate_to_datetime(retry)
        except (ValueError, OverflowError):
            raise httpx.RemoteProtocolError('Invalid Retry-After header') from None
        if retry_at.tzinfo is None:
            raise httpx.RemoteProtocolError('Invalid Retry-After header')
        delay = (retry_at - now).total_seconds()
    if reset is not None:
        try:
            stamp = float(reset)
        except ValueError:
            raise httpx.RemoteProtocolError('Invalid X-RateLimit-Reset header') from None
        if not isfinite(stamp):
            raise httpx.RemoteProtocolError('Invalid X-RateLimit-Reset header')
        delay = stamp / (1000 if stamp > 1e11 else 1) - now.timestamp()
    return max(1., delay)


def _rate_limit(response: httpx.Response) -> tuple[float, bool]:
    try:
        retry = response.headers.get('Retry-After', '60')
        reset = response.headers.get('X-RateLimit-Reset')
        try:
            metadata = json.loads(response.read()).get('error', {}).get('metadata', {})
        except (ValueError, AttributeError):
            metadata = {}
        reset = reset or metadata.get('headers', {}).get('X-RateLimit-Reset')
        return _retry_delay(retry, reset, datetime.now(timezone.utc)), 'day' in metadata.get('limit_source', '')
    finally:
        if not response.is_closed:
            response.close()


class OpenRouterQuota:
    def __init__(self, path: Path, stop: Event, lane: str = 'fresh', publications: Path | None = None,
                 revision: str | None = None):
        self.path = path
        self.stop = stop
        self.lane = lane
        self.archive = schema_name(publications) if publications else None
        self.revision = revision
        with connect(path) as db, transaction(db):
            if has_table(db, 'quota_limits'):
                return
            initialize(db, path, """
                CREATE TABLE IF NOT EXISTS requests (sent_at timestamptz NOT NULL);
                CREATE INDEX IF NOT EXISTS requests_time ON requests(sent_at);
                ALTER TABLE requests ADD COLUMN IF NOT EXISTS lane text NOT NULL DEFAULT 'fresh';
                CREATE TABLE IF NOT EXISTS quota_limits (
                    id int PRIMARY KEY, minute_limit int NOT NULL, history_minute int NOT NULL,
                    fresh_day int NOT NULL, history_day int NOT NULL,
                    version bigint NOT NULL DEFAULT 0, provider_reset timestamptz, daily_reset boolean DEFAULT false
                );
            """)
            db.exec_driver_sql("""
                INSERT INTO quota_limits (id, minute_limit, history_minute, fresh_day, history_day)
                VALUES (1, %(minute_limit)s, %(history_minute)s, %(fresh_day)s, %(history_day)s)
                ON CONFLICT DO NOTHING
            """, DEFAULT_LIMITS)

    def configure(self, values: dict[str, int]) -> None:
        if (values.keys() != DEFAULT_LIMITS.keys() or any(type(v) != int or not 0 <= v <= 1000 for v in values.values())
                or not 0 < values['minute_limit'] or values['history_minute'] > values['minute_limit']
                or values['fresh_day'] + values['history_day'] > 1000):
            raise ValueError('invalid_quota')
        with connect(self.path) as db, transaction(db):
            lock_writes(db, self.path)
            db.exec_driver_sql("""
                UPDATE quota_limits SET minute_limit=%(minute_limit)s, history_minute=%(history_minute)s,
                    fresh_day=%(fresh_day)s, history_day=%(history_day)s, version=version+1 WHERE id=1
            """, values)

    def reserve(self) -> float:
        blocked = None
        with connect(self.path) as db, transaction(db):
            lock_writes(db, self.path)
            now = _reservation_time(db)
            limits = db.exec_driver_sql('SELECT * FROM quota_limits').mappings().one()
            day = now.astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
            minute = now - timedelta(minutes=1)
            db.exec_driver_sql("DELETE FROM requests WHERE sent_at < %s AND sent_at <= %s", (day, minute))
            rows = db.exec_driver_sql('SELECT sent_at, lane FROM requests ORDER BY sent_at').all()
            today = [lane for stamp, lane in rows if stamp >= day]
            history = self.lane == 'history'
            daily = (len(today) >= limits['fresh_day'] + limits['history_day'] or
                     history and today.count('history') >= limits['history_day'])
            until = day + timedelta(days=1) if daily else now
            windows = [(limits['minute_limit'], [t for t, _ in rows if t > minute])]
            if history:
                windows.append((limits['history_minute'], [t for t, lane in rows if t > minute and lane == 'history']))
            for ceiling, stamps in windows:
                if not ceiling:
                    until = max(until, day + timedelta(days=1))
                elif len(stamps) >= ceiling:
                    until = max(until, stamps[-ceiling] + timedelta(minutes=1))
            if limits['provider_reset'] and limits['provider_reset'] > now:
                until = max(until, limits['provider_reset'])
                daily = daily or bool(limits['daily_reset'])
            if self.archive and history and until == now and RevisionQueue.fresh_waiting(db, self.archive):
                until = now + timedelta(seconds=1)
            if self.revision:
                assert self.archive is not None
                RevisionQueue.mark_quota_wait(db, self.archive, self.revision, limits['version'] if until > now else None)
            if until > now:
                blocked = QuotaWait(until, limits['version'], daily)
            else:
                db.exec_driver_sql('INSERT INTO requests VALUES (%s,%s)', (now, self.lane))
        if blocked and self.revision:
            raise blocked
        return (blocked.until - now).total_seconds() if blocked else 0

    def send(self, model: str, send: Callable[[], httpx.Response]) -> httpx.Response:
        if not (model.endswith(':free') or model == 'openrouter/free'):
            return send()
        delay = 0.0
        while not self.stop.wait(delay):
            delay = self.reserve()
            if delay:
                continue
            response = send()
            if response.status_code != 429:
                return response
            delay, daily = _rate_limit(response)
            if self.revision:
                with connect(self.path) as db, transaction(db):
                    lock_writes(db, self.path)
                    db.exec_driver_sql("""
                        WITH incoming AS (SELECT now() + %s * interval '1 second' AS reset_at)
                        UPDATE quota_limits SET provider_reset=incoming.reset_at, daily_reset=%s
                        FROM incoming
                        WHERE id=1 AND (provider_reset IS NULL OR provider_reset < incoming.reset_at)
                    """, (delay, daily))
                delay = 0
        raise InterruptedError('runtime_stopped')


class QuotaTransport(httpx.HTTPTransport):
    def __init__(self, quota: OpenRouterQuota):
        super().__init__()
        self.quota = quota

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        send = super().handle_request
        return self.quota.send(json.loads(request.content)['model'], lambda: send(request))
