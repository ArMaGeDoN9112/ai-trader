import asyncio
from collections.abc import AsyncIterator
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
import unittest
from unittest.mock import patch

import httpx

from news_futures.llm_clients.quota import OpenRouterQuota, _rate_limit, _retry_delay
from news_futures.storage.database import connect


class RetryAfterTest(unittest.TestCase):
    now = datetime(2026, 11, 24, 12, tzinfo=timezone.utc)

    def test_numeric_delay(self) -> None:
        self.assertEqual(_retry_delay('7', None, self.now), 7)

    def test_http_date(self) -> None:
        header = format_datetime(self.now + timedelta(seconds=25), usegmt=True)
        self.assertEqual(_retry_delay(header, None, self.now), 25)

    def test_invalid_header(self) -> None:
        with self.assertRaisesRegex(httpx.RemoteProtocolError, 'Invalid Retry-After header'):
            _retry_delay('invalid', None, self.now)

    def test_rate_limit_accepts_a_closed_async_response(self) -> None:
        class AsyncBody(httpx.AsyncByteStream):
            async def __aiter__(self) -> AsyncIterator[bytes]:
                yield b'{}'

        response = httpx.Response(429, headers={'Retry-After': '7'}, stream=AsyncBody())
        asyncio.run(response.aread())
        self.assertEqual(_rate_limit(response), (7, False))


class QuotaTest(unittest.TestCase):
    def test_limits_are_atomic_and_survive_restart(self) -> None:
        path = Path(self.enterContext(TemporaryDirectory()))
        quota = OpenRouterQuota(path, Event())
        with ThreadPoolExecutor(4) as pool:
            waits = list(pool.map(lambda _: quota.reserve(), range(21)))
        self.assertEqual(waits.count(0), 20)
        reopened = OpenRouterQuota(path, Event())
        self.assertGreater(reopened.reserve(), 0)

    def test_daily_limit_resets_at_utc_midnight(self) -> None:
        path = Path(self.enterContext(TemporaryDirectory()))
        quota = OpenRouterQuota(path, Event())
        now = datetime(2026, 11, 24, 12, tzinfo=timezone.utc)
        day_start = now.replace(hour=0)
        with connect(path) as db:
            db.exec_driver_sql('INSERT INTO requests SELECT %s FROM generate_series(1,1000)', (day_start,))
        with patch('news_futures.llm_clients.quota._reservation_time', side_effect=[now, day_start + timedelta(days=1)]):
            self.assertEqual(quota.reserve(), 12 * 3600)
            self.assertEqual(quota.reserve(), 0)

    def test_earlier_provider_reset_preserves_later_daily_limit(self) -> None:
        path = Path(self.enterContext(TemporaryDirectory()))
        quota = OpenRouterQuota(path, Event(), publications=path, revision='revision')
        daily_limit = httpx.Response(429, headers={'Retry-After': '3600'}, json={
            'error': {'metadata': {'limit_source': 'requests_per_day'}},
        })
        earlier_limit = httpx.Response(429, headers={'Retry-After': '7'})
        statement = 'SELECT provider_reset, daily_reset FROM quota_limits'
        with patch.object(quota, 'reserve', return_value=0), connect(path) as db:
            self.assertEqual(quota.send('model:free', iter([daily_limit, httpx.Response(200)]).__next__).status_code, 200)
            daily_reset = db.exec_driver_sql(statement).one()
            self.assertIsNotNone(daily_reset.provider_reset)
            self.assertTrue(daily_reset.daily_reset)
            self.assertEqual(quota.send('model:free', iter([earlier_limit, httpx.Response(200)]).__next__).status_code, 200)
            self.assertEqual(db.exec_driver_sql(statement).one(), daily_reset)

    def test_retry_after_reserves_a_second_request(self) -> None:
        stop = Event()
        path = Path(self.enterContext(TemporaryDirectory()))
        quota = OpenRouterQuota(path, stop)
        responses = iter([httpx.Response(429, headers={'Retry-After': '7'}), httpx.Response(200)])
        with patch.object(stop, 'wait', return_value=False) as wait:
            self.assertEqual(quota.send('model:free', lambda: next(responses)).status_code, 200)
            wait.assert_called_with(7)
        with connect(path) as db:
            self.assertEqual(db.exec_driver_sql('SELECT count(*) FROM requests').scalar_one(), 2)
