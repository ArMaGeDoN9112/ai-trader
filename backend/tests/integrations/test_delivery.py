from concurrent.futures import ThreadPoolExecutor
from collections.abc import Iterator
from datetime import timedelta
import json
from typing import Any
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
import unittest

import httpx
from unittest.mock import patch

from news_futures.config import RuntimeSettings
from news_futures.dataflows.publications import Publication, utc_now
from news_futures.delivery import revision_task
from news_futures.llm_clients.quota import DEFAULT_LIMITS, OpenRouterQuota, QuotaWait, request_counts
from news_futures.storage.database import connect
from news_futures.storage.delivery import claim_delivery, manual_retry, queue_lanes, reserve_deliveries
from news_futures.storage.locks import exclusive_operation
from news_futures.storage.publications import Archive


class DeliveryTest(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.profile = RuntimeSettings(data_dir=self.root, catalog=self.root / 'catalog', account_id='test')
        self.archive = self.enterContext(Archive(self.profile.publications))
        self.archive.initialize_runtime()
        self.quota_path = self.root / 'quota'
        self.enterContext(patch('news_futures.storage.delivery.QUOTA_PATH', self.quota_path))
        self.quota = OpenRouterQuota(self.quota_path, Event())
        self.assertTrue(self.enterContext(exclusive_operation(self.archive.path, 'run')))

    def fresh(self) -> str:
        now = utc_now()
        fresh = Publication('channel', '1', 'https://example.org/post', 'fresh', now, now)
        self.archive.save_batch('channel', 1, [fresh])
        return fresh.revision_key()

    def test_cancel_after_publication_and_expiry_before_claim(self) -> None:
        fresh = self.fresh()
        test = self.archive.enqueue_test('background').revision_key()
        first, second = reserve_deliveries(self.archive)
        self.assertEqual((first[:2], second[:2]), ((fresh, 'fresh'), (test, 'history')))
        self.assertTrue(self.archive.remove_pending(test))
        self.assertIsNone(claim_delivery(self.archive, *second, 'run', 'observation'))
        self.archive.db.exec_driver_sql('UPDATE queue_controls SET timeout_seconds=-1')
        self.assertIsNone(claim_delivery(self.archive, *first, 'run', 'observation'))
        self.assertEqual(reserve_deliveries(self.archive)[0][:2], (fresh, 'history'))
        cursor = self.archive.cursor('channel')
        assert cursor is not None
        self.assertEqual(cursor['pts'], 1)

    def test_concurrent_consumers_duplicate_delivery_and_pause(self) -> None:
        from contextlib import contextmanager
        from types import SimpleNamespace

        entered, released = Event(), Event()
        processed: list[str] = []

        @contextmanager
        def clients(settings: RuntimeSettings, *, revision: str, **kwargs: Any) -> Iterator[tuple[SimpleNamespace, None]]:
            def analyze(archive: Archive, publication: dict[str, Any], result: dict[str, Any], **options: Any) -> None:
                processed.append(revision)
                if revision == history:
                    entered.set()
                    self.assertTrue(released.wait(10))
                result.update(status='context_only')
            from contextlib import nullcontext
            runtime = SimpleNamespace(storage=SimpleNamespace(events=nullcontext), broker=None,
                                      account=SimpleNamespace(position=lambda _: (None, {})), process_revision=analyze)
            yield runtime, None

        history = self.archive.enqueue_test('history').revision_key()
        history_msg, = reserve_deliveries(self.archive)
        with patch('news_futures.delivery.runtime_clients', clients), ThreadPoolExecutor(2) as pool:
            def deliver(msg: tuple[str, str, str]) -> None:
                revision_task.run(self.profile.model_dump_json(), 'run', *msg)

            future = pool.submit(deliver, history_msg)
            try:
                self.assertTrue(entered.wait(10))
                fresh = self.fresh()
                fresh_msg, = reserve_deliveries(self.archive)
                self.assertEqual(queue_lanes(self.archive.db)['history']['active'], 1)
                self.archive.set_queue_paused(True)
                deliver(fresh_msg)
                self.assertEqual(processed, [history])
                self.archive.set_queue_paused(False)
                fresh_msg, = reserve_deliveries(self.archive)
                deliver(fresh_msg)
                deliver(history_msg)
                deliver(fresh_msg)
                self.assertEqual(processed, [history, fresh])
            finally:
                released.set()
            future.result()
        self.assertFalse(any(q['unfinished'] for q in queue_lanes(self.archive.db).values()))

    def test_retry_budget_duplicate_and_manual_retry(self) -> None:
        revision = self.fresh()
        with patch('news_futures.delivery.runtime_clients', side_effect=TimeoutError):
            for attempt in range(3):
                msg, = reserve_deliveries(self.archive)
                revision_task.run(self.profile.model_dump_json(), 'run', *msg)
                revision_task.run(self.profile.model_dump_json(), 'run', *msg)
                self.archive.db.exec_driver_sql('UPDATE revisions SET available_at=now()')
                row = self.archive.db.exec_driver_sql('SELECT attempts, runtime_done FROM revisions').one()
                self.assertEqual(tuple(row), (attempt + 1, attempt == 2))
        self.assertTrue(manual_retry(self.archive, revision))
        self.assertFalse(manual_retry(self.archive, revision))
        self.assertEqual(reserve_deliveries(self.archive)[0][:2], (revision, 'fresh'))

    def test_migration_preserves_legacy_claim_and_recovers_crashed_worker(self) -> None:
        path = self.root / 'legacy'
        with Archive(path) as archive:
            now = utc_now()
            first = Publication('channel', '1', 'https://example.org/1', 'old', now - timedelta(days=1), now)
            second = Publication('channel', '2', 'https://example.org/2', 'new', now, now)
            archive.save_batch('channel', 2, [first, second])
            saved = dict(revision=first.revision_key(), inputs_saved=True, mode='observation', status='processing')
            archive.db.exec_driver_sql("""
                ALTER TABLE revisions ADD COLUMN runtime_done boolean NOT NULL DEFAULT false;
                CREATE INDEX runtime_queue_order ON revisions(ordinal);
                CREATE TABLE runtime_decisions (revision text PRIMARY KEY, result text NOT NULL,
                    ordinal bigint GENERATED BY DEFAULT AS IDENTITY);
            """)
            archive.db.exec_driver_sql('INSERT INTO runtime_decisions(revision,result) VALUES (%s,%s)',
                                       (first.revision_key(), json.dumps(saved)))
            archive.initialize_runtime()
            with exclusive_operation(path, 'legacy-run'):
                fresh, history = reserve_deliveries(archive)
                self.assertEqual((fresh[:2], history[:2]), ((second.revision_key(), 'fresh'), (first.revision_key(), 'history')))
                with Archive(path) as worker, exclusive_operation(path, first.revision_key()):
                    claimed = claim_delivery(worker, *history, 'legacy-run', 'observation')
                    assert claimed is not None
                    self.assertTrue(claimed['result']['inputs_saved'])
                    self.assertFalse(reserve_deliveries(archive))
                recovered, = reserve_deliveries(archive)
                self.assertEqual(recovered[:2], history[:2])
                self.assertNotEqual(recovered[2], history[2])

    def test_lowering_slots_allows_running_jobs_to_finish(self) -> None:
        for i in range(3):
            self.archive.enqueue_test(f'item {i}')
        self.archive.db.exec_driver_sql('UPDATE queue_controls SET history=2')
        first, second = reserve_deliveries(self.archive)
        for msg in (first, second):
            self.assertTrue(self.enterContext(exclusive_operation(self.archive.path, msg[0])))
            with Archive(self.archive.path) as worker:
                self.assertIsNotNone(claim_delivery(worker, *msg, 'run', 'observation'))
        self.archive.db.exec_driver_sql('UPDATE queue_controls SET history=1')
        self.assertEqual(queue_lanes(self.archive.db)['history']['active'], 2)
        self.archive.save_result(dict(revision=first[0], status='context_only'))
        self.assertFalse(reserve_deliveries(self.archive))
        self.archive.save_result(dict(revision=second[0], status='context_only'))
        self.assertEqual(len(reserve_deliveries(self.archive)), 1)

    def test_provider_reset_survives_worker_restart(self) -> None:
        revision = self.fresh()
        reserve_deliveries(self.archive)
        quota = OpenRouterQuota(self.quota_path, Event(), 'fresh', self.archive.path, revision)
        reset = int((utc_now() + timedelta(hours=2)).timestamp()) * 1000
        response = httpx.Response(429, json={'error': {'metadata': {'headers': {'X-RateLimit-Reset': str(reset)},
                                                                    'limit_source': 'openrouter_free_tier_per_day'}}})
        with self.assertRaises(QuotaWait) as first:
            quota.send('model:free', lambda: response)
        with self.assertRaises(QuotaWait) as reopened:
            OpenRouterQuota(self.quota_path, Event(), 'fresh', self.archive.path, revision).reserve()
        self.assertTrue(reopened.exception.daily)
        self.assertEqual(reopened.exception.until, first.exception.until)
        self.assertAlmostEqual(reopened.exception.until.timestamp(), reset / 1000, delta=1)
        self.assertEqual(request_counts(self.quota_path)['day'], 1)

    def test_quota_windows_priority_borrowing_and_live_budget(self) -> None:
        fresh = self.fresh()
        test = self.archive.enqueue_test('history').revision_key()
        reserve_deliveries(self.archive)
        def quota(lane: str, revision: str) -> OpenRouterQuota:
            return OpenRouterQuota(self.quota_path, Event(), lane, self.archive.path, revision)
        foreground, background = quota('fresh', fresh), quota('history', test)
        limits = dict(minute_limit=2, history_minute=1, fresh_day=1, history_day=3)
        self.quota.configure(limits)
        background.reserve()
        with self.assertRaises(QuotaWait):
            background.reserve()
        foreground.reserve()
        with self.assertRaises(QuotaWait):
            foreground.reserve()
        with connect(self.quota_path) as db:
            db.exec_driver_sql("UPDATE requests SET sent_at=now()-interval '61 seconds'")
        with self.assertRaises(QuotaWait):
            background.reserve()
        foreground.reserve()
        self.assertEqual(request_counts(self.quota_path)['borrowed'], 1)
        background.reserve()
        with self.assertRaises(QuotaWait) as blocked:
            background.reserve()
        self.assertTrue(blocked.exception.daily)
        self.quota.configure(DEFAULT_LIMITS)
        self.assertEqual(background.reserve(), 0)
        self.assertEqual(request_counts(self.quota_path)['day'], 5)
