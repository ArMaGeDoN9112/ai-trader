from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
import unittest
from unittest.mock import patch

import httpx

from news_futures.llm_clients.quota import OpenRouterQuota
from news_futures.storage.database import connect


class QuotaTest(unittest.TestCase):
    def test_limits_are_atomic_and_survive_restart(self) -> None:
        path = Path(self.enterContext(TemporaryDirectory()))
        quota = OpenRouterQuota(path, Event())
        with ThreadPoolExecutor(4) as pool:
            waits = list(pool.map(lambda _: quota.reserve(), range(21)))
        self.assertEqual(waits.count(0), 20)
        reopened = OpenRouterQuota(path, Event())
        self.assertGreater(reopened.reserve(), 0)
        with connect(path) as db:
            db.exec_driver_sql("UPDATE requests SET sent_at = date_trunc('day', now(), 'UTC')")
            db.exec_driver_sql("INSERT INTO requests SELECT date_trunc('day', now(), 'UTC') FROM generate_series(1,980)")
            self.assertGreater(reopened.reserve(), 0)
            db.exec_driver_sql("UPDATE requests SET sent_at = now() - interval '25 hours'")
        self.assertEqual(reopened.reserve(), 0)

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
