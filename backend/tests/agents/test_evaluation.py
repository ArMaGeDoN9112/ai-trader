from argparse import Namespace
from contextlib import contextmanager, redirect_stdout
from datetime import datetime, timedelta, timezone
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Iterator
from unittest import TestCase
from unittest.mock import patch

from news_futures.agents.routing import PublicationRouter
from news_futures import benchmark
from news_futures.common.paths import DECISIONS_SETTINGS, EVENT_SETTINGS
from news_futures.latency import QuoteHistory, event_delay
from news_futures.schemas.company import MarketObservation


class EvaluationTest(TestCase):
    def test_latency_uses_saved_start_and_keeps_missing_legacy_times(self) -> None:
        publication = {'published_at': '2026-01-01T10:00:00Z', 'received_at': '2026-01-01T10:00:01Z',
                       'source': 'channel', 'text': 'News'}
        result = {'revision': 'r', 'status': 'skipped', 'at': '2026-01-01T10:00:10Z'}
        with TemporaryDirectory() as tmp:
            legacy = event_delay(Path(tmp), publication, result, QuoteHistory([]))
            current = event_delay(Path(tmp), publication, result | {'queue_wait_ms': 4000,
                                  'processing_started_at': '2026-01-01T10:00:03Z'}, QuoteHistory([]))
        self.assertIsNone(legacy['seconds']['queue'])
        self.assertIsNone(legacy['seconds']['processing'])
        self.assertEqual(current['seconds'], {'delivery': 1, 'queue': 2, 'processing': 7, 'receipt_to_decision': 9})

    def test_edited_publication_uses_edition_clock_and_no_future_or_stale_quotes(self) -> None:
        at = datetime(2026, 1, 1, tzinfo=timezone.utc)
        def stamp(seconds: int) -> str:
            return (at + timedelta(seconds=seconds)).isoformat()

        def quote(seen: int, received: int, price: float) -> MarketObservation:
            return MarketObservation.model_validate({
                'contract_id': 'f', 'price_unit': 'points', 'received_at': at + timedelta(seconds=received),
                'market': {'observed_at': at + timedelta(seconds=seen), 'last_price': price},
                'limit_buy_available': True, 'limit_sell_available': True,
            })

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = root / 'decisions/r/candidates'
            path.mkdir(parents=True)
            (path / 'a.json').write_text(json.dumps({'decided_at': stamp(20), 'proposal': {'contract_id': 'f'}}))
            row = event_delay(root, {'published_at': stamp(-100), 'edited_at': stamp(0), 'received_at': stamp(10),
                                     'source': 'channel', 'text': 'Edit'},
                              {'at': stamp(25), 'queue_wait_ms': 2000, 'status': 'candidate', 'revision': 'r'},
                              QuoteHistory([quote(0, 0, 100), quote(9, 12, 200), quote(20, 20, 110)]))
        self.assertEqual(row['seconds'], {'delivery': 10, 'queue': 2, 'processing': 8, 'receipt_to_decision': 10})
        self.assertEqual(row['market_bps'], {'before_receipt': 0, 'receipt_to_decision': 1000, 'next_5m': None})

    def test_benchmark_scores_all_cases_and_compares_each_dimension(self) -> None:
        class Archive:
            def history(self) -> list[Any]:
                return []

        @contextmanager
        def archive(path: Path) -> Iterator[Archive]:
            yield Archive()

        with TemporaryDirectory() as tmp, patch.object(benchmark, 'EventArchive', archive), patch.object(
            PublicationRouter, 'route', return_value={'links': [], 'status': 'completed', 'error': None}
        ), patch.object(benchmark, 'match_route', return_value={'event_id': 'new', 'kind': 'unmatched',
                                                                'assessment': None}), redirect_stdout(StringIO()):
            args = Namespace(config=DECISIONS_SETTINGS, event_config=EVENT_SETTINGS, directory=Path(tmp) / 'run',
                             baseline=None)
            benchmark.run(args)
            report = json.loads((args.directory / 'report.json').read_bytes())
            self.assertEqual(len(report['results']), 41)
            self.assertTrue(report['results']['headline']['checks']['companies'])
            self.assertFalse(report['results']['sber-copy']['checks']['novelty'])
            previous = json.loads(json.dumps(report))
            previous['results']['headline']['checks']['companies'] = False
            previous['results']['sber-copy']['checks']['novelty'] = True
            self.assertEqual(benchmark.compare(report, previous), {
                'improvements': [{'case': 'headline', 'check': 'companies'}],
                'regressions': [{'case': 'sber-copy', 'check': 'novelty'}],
            })
