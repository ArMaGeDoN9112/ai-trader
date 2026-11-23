from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import json
from pathlib import Path
from threading import Event

import httpx

from news_futures.common.paths import PACKAGE
from news_futures.storage.database import connect, has_table, initialize, lock_writes, read_archive, transaction


QUOTA_PATH = PACKAGE.parents[1] / '.local' / 'openrouter-quota'


def request_counts(path: Path = QUOTA_PATH) -> dict[str, int]:
    with read_archive(path) as db:
        if not has_table(db, 'requests'):
            return {'minute': 0, 'day': 0}
        return dict(db.exec_driver_sql("""
            SELECT count(*) FILTER (WHERE sent_at > now() - interval '1 minute') AS minute,
                   count(*) FILTER (WHERE sent_at >= date_trunc('day', now(), 'UTC')) AS day
            FROM requests
        """).mappings().one())


class OpenRouterQuota:
    def __init__(self, path: Path, stop: Event):
        self.path = path
        self.stop = stop
        with connect(path) as db, transaction(db):
            initialize(db, path, """
                CREATE TABLE IF NOT EXISTS requests (sent_at timestamptz NOT NULL);
                CREATE INDEX IF NOT EXISTS requests_time ON requests(sent_at);
            """)

    def reserve(self) -> float:
        with connect(self.path) as db, transaction(db):
            lock_writes(db, self.path)
            now = db.exec_driver_sql('SELECT clock_timestamp()').scalar_one()
            day = now.astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
            minute = now - timedelta(minutes=1)
            db.exec_driver_sql("DELETE FROM requests WHERE sent_at < %s AND sent_at <= %s", (day, minute))
            wait = db.exec_driver_sql("""
                SELECT extract(epoch FROM greatest(
                    CASE WHEN count(*) FILTER (WHERE sent_at >= %s) >= 1000 THEN %s::timestamptz END,
                    CASE WHEN count(*) FILTER (WHERE sent_at > %s) >= 20
                         THEN min(sent_at) FILTER (WHERE sent_at > %s) + interval '1 minute' END
                ) - %s)
                FROM requests
            """, (day, day + timedelta(days=1), minute, minute, now)).scalar_one()
            if wait is not None:
                return float(wait)
            db.exec_driver_sql('INSERT INTO requests VALUES (%s)', (now,))
            return 0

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
            if not response.is_closed:
                response.close()
            if retry.isdigit():
                delay = max(1, int(retry))
            else:
                delay = max(1, (parsedate_to_datetime(retry) - datetime.now(timezone.utc)).total_seconds())
        raise InterruptedError('runtime_stopped')


class QuotaTransport(httpx.HTTPTransport):
    def __init__(self, quota: OpenRouterQuota):
        super().__init__()
        self.quota = quota

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        send = super().handle_request
        return self.quota.send(json.loads(request.content)['model'], lambda: send(request))
