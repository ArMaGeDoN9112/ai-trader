from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import json
from pathlib import Path
from threading import Event

import httpx

from news_futures.common.paths import PACKAGE
from news_futures.storage.database import connect, has_table, initialize, lock_writes, schema_name, transaction


QUOTA_PATH = PACKAGE.parents[1] / '.local' / 'openrouter-quota'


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
                    id int PRIMARY KEY, minute_limit int NOT NULL DEFAULT 20, history_minute int NOT NULL DEFAULT 10,
                    fresh_day int NOT NULL DEFAULT 400, history_day int NOT NULL DEFAULT 600,
                    version bigint NOT NULL DEFAULT 0, provider_reset timestamptz, daily_reset boolean DEFAULT false
                );
                INSERT INTO quota_limits (id) VALUES (1) ON CONFLICT DO NOTHING;
            """)

    def configure(self, values: dict[str, int]) -> None:
        if (values.keys() != DEFAULT_LIMITS.keys() or any(type(v) != int or not 0 <= v <= 1000 for v in values.values())
                or not 0 < values['minute_limit'] or values['history_minute'] > values['minute_limit']
                or values['fresh_day'] + values['history_day'] > 1000):
            raise ValueError('invalid_quota')
        with connect(self.path) as db, transaction(db):
            lock_writes(db, self.path)
            db.exec_driver_sql("""
                UPDATE quota_limits SET minute_limit=%s, history_minute=%s, fresh_day=%s, history_day=%s,
                    version=version+1 WHERE id=1
            """, tuple(values[k] for k in DEFAULT_LIMITS))

    def reserve(self) -> float:
        blocked = None
        with connect(self.path) as db, transaction(db):
            lock_writes(db, self.path)
            now = db.exec_driver_sql('SELECT clock_timestamp()').scalar_one()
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
            if self.archive and history and until == now:
                waiting = db.exec_driver_sql(f"""
                    SELECT EXISTS (SELECT 1 FROM {self.archive}.revisions LEFT JOIN {self.archive}.runtime_decisions USING (revision)
                        CROSS JOIN {self.archive}.queue_controls
                        WHERE lane='fresh' AND quota_version IS NOT NULL AND NOT runtime_done AND status!='removed'
                        AND coalesce((result::json->>'deadline_at')::timestamptz,
                                     (publication::json->>'received_at')::timestamptz + timeout_seconds * interval '1 second') > now()
                        AND fresh>0 AND NOT EXISTS (SELECT 1 FROM {self.archive}.queue_pause))
                """).scalar_one()
                if waiting:
                    until = now + timedelta(seconds=1)
            if self.revision:
                db.exec_driver_sql(f'UPDATE {self.archive}.revisions SET quota_version=%s WHERE revision=%s',
                                   (limits['version'] if until > now else None, self.revision))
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
            retry = response.headers.get('Retry-After', '60')
            reset = response.headers.get('X-RateLimit-Reset')
            try:
                metadata = json.loads(response.read()).get('error', {}).get('metadata', {})
            except (ValueError, AttributeError):
                metadata = {}
            reset = reset or metadata.get('headers', {}).get('X-RateLimit-Reset')
            if not response.is_closed:
                response.close()
            if retry.isdigit():
                delay = max(1, int(retry))
            else:
                delay = max(1, (parsedate_to_datetime(retry) - datetime.now(timezone.utc)).total_seconds())
            if reset is not None:
                stamp = float(reset)
                delay = max(1, stamp / (1000 if stamp > 1e11 else 1) - datetime.now(timezone.utc).timestamp())
            if self.revision:
                with connect(self.path) as db, transaction(db):
                    lock_writes(db, self.path)
                    db.exec_driver_sql("""
                        UPDATE quota_limits SET provider_reset=greatest(provider_reset, now()+%s * interval '1 second'),
                            daily_reset=%s WHERE id=1
                    """, (delay, 'day' in metadata.get('limit_source', '')))
                delay = 0
        raise InterruptedError('runtime_stopped')


class QuotaTransport(httpx.HTTPTransport):
    def __init__(self, quota: OpenRouterQuota):
        super().__init__()
        self.quota = quota

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        send = super().handle_request
        return self.quota.send(json.loads(request.content)['model'], lambda: send(request))
