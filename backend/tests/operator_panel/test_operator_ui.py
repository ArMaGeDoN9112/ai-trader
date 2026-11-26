from collections.abc import Callable
from contextlib import closing
from datetime import timedelta
from http.client import HTTPConnection
import json
from pathlib import Path
import os
from socket import create_server
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread
import time
from typing import Any
import unittest
from unittest.mock import Mock, patch
from urllib.request import urlopen
from uuid import uuid4

import httpx
from fastapi.testclient import TestClient
from uvicorn import Config, Server
from websockets.sync.client import connect

from news_futures.agents.analysis import TEAM_DIRECTORY
from news_futures.api.server import Operator, create_app
from news_futures.api.settings import Preferences
from news_futures.api.supervisor import Worker
from news_futures.api.worker import _wait_for_stop
from news_futures.storage.database import connect as database_connect
from news_futures.storage.database import transaction
from news_futures.storage.events import EventArchive
from news_futures.storage.delivery import RevisionQueue
from news_futures.storage.locks import exclusive_operation
from news_futures.config import RuntimeSettings
from news_futures.common.artifacts import replace_json
from news_futures.storage.publications import Archive
from news_futures.dataflows.publications import Publication, utc_now


CONTROLLED_WORKER = """
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sys
from threading import Event, Thread
import time

from news_futures.storage.publications import Archive

directory, run_id = Path(sys.argv[1]), sys.argv[2]
profile = json.loads(sys.stdin.readline())
stop = Event()

def wait_for_stop():
    os.read(sys.stdin.fileno(), 1)
    stop.set()

Thread(target=wait_for_stop, daemon=True).start()
with (directory / 'starts').open('a') as starts:
    starts.write(run_id + '\\n')

while not (directory / 'ready').exists():
    if stop.wait(0.01):
        raise SystemExit(0)

with Archive(directory / 'publications') as archive:
    archive.initialize_runtime()
    while not stop.is_set():
        control = (directory / 'control').read_text()
        if control == 'crash':
            print('token-private-value', file=sys.stderr, flush=True)
            print(json.dumps({'failure': 'token-private-value'}), flush=True)
            raise SystemExit(7)
        if control == 'empty':
            checked_at = datetime.now(timezone.utc)
            position = None
        else:
            checked_at = datetime.now(timezone.utc) - timedelta(minutes=2 if control == 'stale' else 0)
            position = {'contract_id': 'future', 'side': 'long', 'quantity': 2, 'id': 'secret-cycle-id'}
        last = {'checked_at': checked_at.isoformat(), 'position': position,
                'protection': {'status': 'confirmed' if position else 'none', 'token': 'token-private-value'}}
        status = profile | {'run_id': run_id, 'confirmed': True, 'last_confirmed': last, 'broker': 'connected'}
        if control == 'offline':
            status.update(confirmed=False, broker='blocked', error='token-private-value')
        archive.save_broker_status(status, last)
        print(json.dumps({'source': 'example', 'ok': control != 'offline', 'ready': True}), flush=True)
        stop.wait(0.02)

time.sleep(0.25)
with (directory / 'stops').open('a') as stops:
    stops.write(run_id + '\\n')
"""


class WorkerControlTest(unittest.TestCase):
    def test_closing_parent_pipe_cancels_runtime(self) -> None:
        reader, writer = os.pipe()
        self.addCleanup(os.close, reader)
        os.close(writer)
        cancel = Mock()
        _wait_for_stop(reader, cancel)
        cancel.assert_called_once_with()


class ServiceHealthTest(unittest.TestCase):
    def test_llm_health_reports_each_provider_and_shares_recent_checks(self) -> None:
        worker = Worker(Path(self.enterContext(TemporaryDirectory())), {}, [], b'')
        operator = Operator(worker, [])
        client = self.enterContext(TestClient(create_app(operator, 'testserver')))
        path = '/api/llm-health'
        session = {'X-Operator-Session': operator.session}
        self.assertEqual(client.get(path).status_code, 403)
        requests: list[str] = []

        def respond(request: httpx.Request) -> httpx.Response:
            requests.append(str(request.url))
            if request.url.host == 'api.groq.com':
                self.assertEqual(request.headers['Authorization'], 'Bearer groq-secret')
                return httpx.Response(200, json={'data': []})
            self.assertEqual(request.headers['Authorization'], 'Bearer openrouter-secret')
            raise httpx.ConnectError('private network details', request=request)

        with patch('news_futures.api.server.load_token', side_effect=lambda provider, key: provider + '-secret'), \
                patch('news_futures.api.server.httpx.AsyncClient', return_value=httpx.AsyncClient(
                    transport=httpx.MockTransport(respond),
                )):
            response = client.get(path, headers=session)
            self.assertEqual(response.status_code, 200)
            self.assertEqual(client.get(path, headers=session).json(), response.json())

        checks = response.json()
        self.assertEqual(checks['groq']['state'], 'connected')
        self.assertIsNone(checks['groq']['reason'])
        self.assertEqual(checks['openrouter']['state'], 'unavailable')
        self.assertEqual(checks['openrouter']['reason'], 'ConnectError')
        self.assertGreaterEqual(checks['openrouter']['latency_ms'], 0)
        self.assertNotIn('private network details', response.text)
        self.assertCountEqual(requests, ['https://api.groq.com/openai/v1/models', 'https://openrouter.ai/api/v1/key'])


class OperatorTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = self.enterContext(TemporaryDirectory())
        self.root = Path(directory)
        self.profile = {'mode': 'observation', 'account_id': 'account'}
        (self.root / 'control').write_text('position', encoding='utf-8')
        worker = Worker(self.root, self.profile, [sys.executable, '-c', CONTROLLED_WORKER, str(self.root)],
                        json.dumps(self.profile).encode())
        web = Path(__file__).resolve().parents[3] / 'frontend' / 'dist'
        self.operator = Operator(worker, ['example'], {
            'company': {'names': ['Компания А'], 'tickers': ['ABC']},
            'other': {'names': ['Компания Б'], 'tickers': ['XYZ']},
        }, frontend=web if os.environ.get('OPERATOR_TEST_CHROME') else None)
        listener = self.enterContext(create_server(('127.0.0.1', 0)))
        self.port = listener.getsockname()[1]
        app = create_app(self.operator, f'127.0.0.1:{self.port}')
        server = Server(Config(app, log_level='warning', ws='none'))
        thread = Thread(target=server.run, kwargs={'sockets': [listener]})
        thread.start()
        self.addCleanup(thread.join, 5)
        self.addCleanup(setattr, server, 'should_exit', True)
        deadline = time.monotonic() + 5
        while not server.started and thread.is_alive() and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertTrue(server.started)
        self.origin = f'http://127.0.0.1:{self.port}'
        status, body = self.request('GET', '/api/session')
        self.assertEqual(status, 200)
        self.session = json.loads(body)['session']

    def mock_market(self) -> None:
        self.operator.share_companies = {'share-a': 'company', 'share-b': 'other'}
        folder = self.root / 'futures-catalog'
        folder.mkdir()
        now = utc_now()
        future = (now + timedelta(days=30)).isoformat()
        assets = []
        for uid, ticker, asset, share in [
            ('future', 'ABCZ6', 'ABC', 'share-a'), ('other-future', 'XYZZ6', 'XYZ', 'share-b'),
            ('old-future', 'ABCZ5', 'ABC', 'share-a'), ('paused-future', 'PAUSED', 'ABC', 'share-a'),
            ('gold', 'GOLDZ6', 'Золото', None),
        ]:
            assets.append({'name': asset, 'underlying_position_uid': share, 'contracts': [{
                'uid': uid, 'ticker': ticker, 'expiration': future, 'api_trade_available': True,
                'last_trade': (now - timedelta(days=1)).isoformat() if uid == 'old-future' else future,
            }]})
        replace_json(folder / 'catalog.json', {'assets': assets})

        def respond(request: httpx.Request) -> httpx.Response:
            payload = json.loads(request.content)
            if request.url.path.endswith('/GetSandboxPortfolio'):
                self.assertEqual(payload, {'accountId': 'account'})
                return httpx.Response(200, json={'accountId': 'account', 'totalAmountPortfolio': {
                    'currency': 'rub', 'units': '123456', 'nano': 780000000,
                }})
            ids = payload['instrumentId']
            self.assertNotIn('old-future', ids)
            if request.url.path.endswith('/GetTradingStatuses'):
                return httpx.Response(200, json={'tradingStatuses': [
                    {'instrumentUid': uid, 'apiTradeAvailableFlag': True, 'limitOrderAvailableFlag': uid != 'paused-future'}
                    for uid in ids
                ]})
            self.assertTrue(request.url.path.endswith('/GetLastPrices'))
            self.assertNotIn('paused-future', ids)
            return httpx.Response(200, json={'lastPrices': [
                {'instrumentUid': uid} if uid == 'gold' else {
                    'instrumentUid': uid, 'price': {'units': '123', 'nano': 450000000}, 'time': now.isoformat(),
                } for uid in ids
            ]})

        self.enterContext(patch('news_futures.api.server.sandbox_client', side_effect=lambda *args, **kwargs:
                                httpx.Client(transport=httpx.MockTransport(respond))))

    def test_tickers_only_include_open_futures_and_attach_last_prices(self) -> None:
        self.mock_market()
        self.assertEqual(self.request('GET', '/api/tickers')[0], 403)
        code, body = self.request('GET', '/api/tickers', **{'X-Operator-Session': self.session})
        self.assertEqual(code, 200)
        rows = {row['uid']: row for row in json.loads(body)['tickers']}
        self.assertEqual(set(rows), {'future', 'other-future', 'gold'})
        self.assertEqual(rows['future']['company_id'], 'company')
        self.assertEqual(rows['future']['price'], '123.450000000')
        self.assertNotIn('price', rows['gold'])

    def test_corrupt_market_catalog_is_reported_as_unavailable(self) -> None:
        folder = self.root / 'futures-catalog'
        folder.mkdir()
        for content in ('{', '[]'):
            with self.subTest(content=content):
                (folder / 'catalog.json').write_text(content, encoding='utf-8')
                code, body = self.request('GET', '/api/tickers', **{'X-Operator-Session': self.session})
                self.assertEqual((code, json.loads(body)), (503, {'result': 'market_unavailable'}))

    def test_account_balance_is_available_with_stopped_worker_and_requires_a_local_session(self) -> None:
        self.mock_market()
        path = '/api/account-balance'
        session = {'X-Operator-Session': self.session}
        self.assertEqual(self.request('GET', path)[0], 403)
        self.assertEqual(self.overview()['worker'], 'stopped')
        code, body = self.request('GET', path, **session)
        self.assertEqual(code, 200)
        self.assertEqual(json.loads(body)['equity'], '123456.780000000')

        self.operator.worker.profile['account_id'] = 'another-account'

        def wrong_account(request: httpx.Request) -> httpx.Response:
            self.assertEqual(json.loads(request.content), {'accountId': 'another-account'})
            return httpx.Response(200, json={'accountId': 'account', 'totalAmountPortfolio': {
                'currency': 'rub', 'units': '0', 'nano': 0,
            }})

        with patch('news_futures.api.server.sandbox_client', return_value=httpx.Client(
            transport=httpx.MockTransport(wrong_account),
        )):
            code, body = self.request('GET', path, **session)
        self.assertEqual((code, json.loads(body)), (503, {'result': 'balance_unavailable'}))
        self.assertEqual(self.overview()['worker'], 'stopped')

    def request(self, method: str, path: str, *, body: object = None, **headers: str) -> tuple[int, str]:
        connection = HTTPConnection('127.0.0.1', self.port, timeout=3)
        try:
            if body is not None:
                headers['Content-Type'] = 'application/json'
            connection.request(method, path, body=json.dumps(body) if body is not None else None, headers=headers)
            response = connection.getresponse()
            return response.status, response.read().decode()
        finally:
            connection.close()

    def overview(self) -> dict[str, Any]:
        code, body = self.request('GET', '/api/overview', **{'X-Operator-Session': self.session})
        self.assertEqual(code, 200)
        return dict(json.loads(body))

    def command(self, name: str, session: str | None = None) -> tuple[int, str]:
        return self.request('POST', f'/api/{name}', Origin=self.origin,
                            **{'X-Operator-Session': session or self.session})

    def wait_for(self, condition: Callable[[dict[str, Any]], object]) -> dict[str, Any]:
        deadline = time.monotonic() + 5
        while True:
            status = self.overview()
            if condition(status):
                return status
            if time.monotonic() >= deadline:
                self.fail(f'Expected state not reached: {status}')
            time.sleep(0.02)

    def control(self, value: str) -> None:
        temporary = self.root / 'control.tmp'
        temporary.write_text(value, encoding='utf-8')
        temporary.replace(self.root / 'control')

    def test_commands_require_a_local_session_and_same_origin(self) -> None:
        session = {'X-Operator-Session': self.session}
        for path in ('/api/overview', '/api/news', '/api/queue'):
            with self.subTest(path=path):
                self.assertEqual(self.request('GET', path)[0], 403)
        self.assertEqual(self.request('POST', '/api/queue/pause', Origin=self.origin, body={'paused': True})[0], 403)
        self.assertEqual(self.request('POST', '/api/queue/pause?ignored=1', Origin=self.origin,
                                      body={'paused': True}, **session)[0], 404)
        self.assertEqual(self.request('POST', '/api/start', Origin=self.origin)[0], 403)
        self.assertEqual(self.request('POST', '/api/start', Origin='https://example.org', **session)[0], 403)
        self.assertEqual(self.request('POST', '/api/start', **session)[0], 403)
        self.assertEqual(self.request('POST', '/api/testing', Origin=self.origin, body={'text': 'Новость'})[0], 403)
        self.assertEqual(self.request('POST', '/api/testing', Origin='https://example.org',
                                      body={'text': 'Новость'}, **session)[0], 403)
        self.assertEqual(self.request('POST', '/api/testing', Origin=self.origin, body={'text': ' '}, **session)[0], 400)
        status, body = self.request('POST', '/api/testing', Origin=self.origin,
                                    body={'text': 'x' * 32768}, **session)
        self.assertEqual((status, json.loads(body)), (400, {'result': 'invalid_test_news'}))
        self.assertEqual(self.request('GET', '/api/session', Host='example.org')[0], 403)
        self.assertEqual(self.request('GET', '/api/start', **session)[0], 404)
        self.assertEqual(self.overview()['worker'], 'stopped')
        self.assertFalse((self.root / 'operator-commands.jsonl').exists())

    def test_queue_removal_preserves_archive_and_rejects_claimed_news(self) -> None:
        headers = {'Origin': self.origin, 'X-Operator-Session': self.session}
        revisions = []
        for message in ('Первая', 'Вторая'):
            status, body = self.request('POST', '/api/testing', body={'text': message}, **headers)
            self.assertEqual(status, 202)
            revisions.append(json.loads(body)['revision'])
        status, body = self.request('GET', '/api/queue', **headers)
        self.assertEqual(status, 200)
        self.assertEqual([row['revision'] for row in json.loads(body)['items']], revisions[::-1])
        self.assertEqual(json.loads(body)['stats'], {'waiting': 2, 'claimed': 0, 'completed': 0, 'context': 0, 'failed': 0})
        with Archive(self.root / 'publications') as archive:
            with exclusive_operation(archive.path, 'panel-test'):
                delivery, = RevisionQueue(archive).reserve()
                self.assertIsNotNone(RevisionQueue(archive).claim(*delivery, 'panel-test', 'observation'))
        for revision, expected in zip(revisions, (409, 200)):
            self.assertEqual(self.request('POST', '/api/queue/remove', body={'revision': revision}, **headers)[0],
                             expected)
        with Archive(self.root / 'publications') as archive:
            self.assertEqual(len(archive.report()['revisions']), 2)
            self.assertEqual([row['revision'] for row in RevisionQueue(archive).pending_revisions()], revisions[:1])

            archive.save_result({'revision': revisions[0], 'status': 'context_only'})
        stats = json.loads(self.request('GET', '/api/queue?before=1', **headers)[1])['stats']
        self.assertEqual(stats, {'waiting': 0, 'claimed': 0, 'completed': 1, 'context': 1, 'failed': 0})

    def test_queue_paginates_from_newest_publication(self) -> None:
        headers = {'Origin': self.origin, 'X-Operator-Session': self.session}
        status, body = self.request('GET', '/api/queue', **headers)
        self.assertEqual(status, 200)
        empty = json.loads(body)
        self.assertEqual(set(empty), {'paused', 'lanes', 'stats', 'quota', 'items', 'next'})
        self.assertEqual(empty['items'], [])
        self.assertIsNone(empty['next'])

        now = utc_now()
        publications = [Publication('telegram:example', str(index), f'https://t.me/example/{index}', str(index),
                                    now - timedelta(seconds=0 if index == 0 else 30 + (index + 1) // 2), now)
                        for index in range(51)]
        arrival_order = publications[1:] + publications[:1]
        with Archive(self.root / 'publications') as archive:
            archive.save_batch('telegram:example', 51, arrival_order)
        newest_first = [item.revision_key() for item in sorted(reversed(arrival_order),
                                                               key=lambda item: item.published_at, reverse=True)]
        status, body = self.request('GET', '/api/queue', **headers)
        self.assertEqual(status, 200)
        first = json.loads(body)
        self.assertEqual([item['revision'] for item in first['items']], newest_first[:50])
        self.assertIsNotNone(first['next'])
        status, body = self.request('GET', f"/api/queue?before={first['next']}", **headers)
        self.assertEqual(status, 200)
        second = json.loads(body)
        self.assertEqual([item['revision'] for item in second['items']], newest_first[50:])
        self.assertEqual(second['stats'], first['stats'])
        self.assertIsNone(second['next'])
        status, _ = self.request('POST', '/api/queue/remove', body={'revision': newest_first[49]}, **headers)
        self.assertEqual(status, 200)
        status, body = self.request('GET', f"/api/queue?before={first['next']}", **headers)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)['items'], second['items'])

    def test_queue_controls_and_final_failure_retry(self) -> None:
        from news_futures.llm_clients.quota import DEFAULT_LIMITS, request_counts

        headers = {'Origin': self.origin, 'X-Operator-Session': self.session}
        quota = self.root / 'quota'
        self.enterContext(patch('news_futures.api.server.QUOTA_PATH', quota))
        self.enterContext(patch('news_futures.api.server.request_counts', side_effect=lambda: request_counts(quota)))
        def post(name: str, body: dict[str, Any]) -> int:
            return self.request('POST', '/api/queue/' + name, body=body, **headers)[0]

        self.assertEqual(post('slots', {'lane': 'history', 'slots': 0}), 200)
        self.assertEqual(post('slots', {'lane': 'fresh', 'slots': 3}), 200)
        self.assertEqual(post('slots', {'lane': 'fresh', 'slots': -1}), 400)
        self.assertEqual(post('slots', {'lane': 'fresh', 'slots': 7}), 400)
        self.assertEqual(post('quota', DEFAULT_LIMITS | {'fresh_day': 401}), 400)
        self.assertEqual(post('quota', DEFAULT_LIMITS | {'history_day': 590}), 200)
        with Archive(self.root / 'publications') as archive:
            revision = archive.enqueue_test('Retry').revision_key()
            archive.save_result(dict(revision=revision, reason='ConnectError', status='failed',
                                     inputs_saved=False, mode='observation'))
        self.assertEqual(post('retry', {'revision': revision}), 200)
        self.assertEqual(post('retry', {'revision': revision}), 409)
        queue = json.loads(self.request('GET', '/api/queue', **headers)[1])
        self.assertEqual(queue['lanes']['history']['unfinished'], 1)
        self.assertEqual(queue['lanes']['history']['slots'], 0)
        self.assertEqual(queue['lanes']['fresh']['slots'], 3)
        self.assertEqual(queue['quota']['history_day'], 590)

    def test_queue_pause_blocks_claims_and_preserves_new_arrivals(self) -> None:
        headers = {'Origin': self.origin, 'X-Operator-Session': self.session}
        url = '/api/queue/pause'
        self.assertEqual(self.request('POST', url, body={'paused': True}, Origin=self.origin)[0], 403)
        self.assertEqual(self.request('POST', url, body={'paused': 'true'}, **headers)[0], 400)
        self.assertEqual(self.request('POST', url, body={'paused': True}, **headers)[0], 200)
        self.assertTrue(json.loads(self.request('GET', '/api/queue', **headers)[1])['paused'])
        with Archive(self.root / 'publications') as archive:
            item = archive.enqueue_test('На паузе')
            self.assertFalse(RevisionQueue(archive).reserve())
        self.assertEqual(self.request('POST', url, body={'paused': False}, **headers)[0], 200)
        with Archive(self.root / 'publications') as archive:
            message, = RevisionQueue(archive).reserve()
            self.assertEqual(message[:2], (item.revision_key(), 'history'))

    def test_source_status_expires_after_the_next_expected_poll_and_grace(self) -> None:
        worker = self.operator.worker
        checked_at = utc_now()
        event = b'{"source":"example","ok":true,"ready":true,"next_poll_in":120}'
        worker.state = 'starting'
        with patch('news_futures.api.supervisor.utc_now', return_value=checked_at) as clock:
            worker._update(event, 'worker')
            clock.return_value = checked_at + timedelta(seconds=119)
            self.assertEqual(self.overview()['sources'], {'example': 'connected'})
            clock.return_value = checked_at + timedelta(seconds=181)
            self.assertEqual(self.overview()['sources'], {'example': 'unknown'})

    def test_mutating_controls_require_session_and_pause_is_durable(self) -> None:
        for action in ('pause', 'settings', 'close'):
            self.assertEqual(self.request('POST', '/api/' + action, body={}, Origin=self.origin)[0], 403)
        self.assertEqual(self.request('GET', '/api/controls')[0], 403)
        headers = {'Origin': self.origin, 'X-Operator-Session': self.session}
        self.assertEqual(self.request('POST', '/api/pause', body={'paused': 'yes'}, **headers)[0], 400)
        self.assertEqual(self.request('POST', '/api/pause', body={'paused': True}, **headers)[0], 200)
        before = self.overview()['pause']
        self.assertTrue(before['paused'])
        self.assertEqual(self.request('POST', '/api/pause', body={'paused': True}, **headers)[0], 200)
        self.assertEqual(self.overview()['pause'], before)
        self.assertTrue(self.operator.worker.controls_state.pause()['paused'])

    def test_two_tabs_share_one_worker_and_stop_waits_for_its_exit(self) -> None:
        self.assertEqual(self.command('start')[0], 202)
        self.assertEqual(self.overview()['worker'], 'starting')
        code, body = self.request('GET', '/api/session')
        self.assertEqual(code, 200)
        second_session = json.loads(body)['session']
        self.assertEqual(self.command('start', second_session)[0], 409)
        (self.root / 'ready').touch()
        status = self.wait_for(lambda view: view['worker'] == 'running')
        self.assertEqual(status['sources'], {'example': 'connected'})
        self.assertEqual(status['account_id'], 'account')
        self.assertEqual(self.command('restart')[0], 202)
        self.assertEqual(self.overview()['worker'], 'stopping')
        self.wait_for(lambda view: view['worker'] == 'running')
        starts = (self.root / 'starts').read_text().splitlines()
        self.assertEqual(len(set(starts)), 2)
        self.assertEqual((self.root / 'stops').read_text().splitlines(), starts[:1])
        self.assertEqual(self.command('stop')[0], 202)
        self.wait_for(lambda view: view['worker'] == 'stopped')
        self.assertEqual((self.root / 'stops').read_text().splitlines(), starts)
        self.assertIsNone(self.overview()['broker']['current'])

    def test_stale_and_failed_checks_leave_history_and_crash_allows_explicit_restart(self) -> None:
        self.assertIsNone(self.overview()['broker']['last_confirmed'])
        (self.root / 'ready').touch()
        self.assertEqual(self.command('start')[0], 202)
        status = self.wait_for(lambda view: view['broker']['current'])
        self.assertEqual(status['broker']['current']['position'],
                         {'contract_id': 'future', 'side': 'long', 'quantity': 2})
        self.assertEqual(status['broker']['current']['protection'], 'confirmed')
        self.control('stale')
        status = self.wait_for(lambda view: view['broker']['current'] is None)
        self.assertEqual(status['broker']['last_confirmed']['position']['quantity'], 2)
        self.control('offline')
        status = self.wait_for(lambda view: view['broker']['state'] == 'blocked')
        self.assertIsNone(status['broker']['current'])
        self.assertEqual(status['broker']['reason'], 'broker_check_failed')
        self.assertNotIn('token-private-value', json.dumps(status))
        self.control('crash')
        status = self.wait_for(lambda view: view['worker'] == 'failed')
        self.assertEqual(status['failure'], 'worker')
        self.assertEqual(status['exit_code'], 7)
        self.assertIsNotNone(status['broker']['last_confirmed'])
        self.control('empty')
        self.assertEqual(self.command('restart')[0], 202)
        status = self.wait_for(lambda view: view['broker']['current'])
        self.assertIsNone(status['broker']['current']['position'])
        self.assertEqual(status['broker']['current']['protection'], 'none')
        journal = (self.root / 'operator-commands.jsonl').read_text()
        self.assertNotIn('token-private-value', journal)
        self.assertNotIn(self.session, journal)

    def test_stop_still_works_if_the_command_journal_cannot_be_written(self) -> None:
        (self.root / 'ready').touch()
        self.assertEqual(self.command('start')[0], 202)
        self.wait_for(lambda view: view['worker'] == 'running')
        journal = self.root / 'operator-commands.jsonl'
        journal.unlink()
        journal.mkdir()
        self.assertEqual(self.command('stop')[0], 202)
        self.assertTrue(self.wait_for(lambda view: view['worker'] == 'stopped')['journal_error'])

    def save_news(self) -> tuple[str, str, Path]:
        now = utc_now() - timedelta(minutes=1)
        source = 'telegram:42'
        linked = Publication(source, '1', 'https://t.me/source/1', '<img src=x onerror=alert(1)> ' + 'Новости. ' * 260,
                             now, now)
        earlier = now - timedelta(seconds=2)
        unlinked = Publication(source, '2', 'https://t.me/source/2', 'Без привязки', earlier, earlier)
        revision = linked.revision_key()
        links = [{'company_id': 'company', 'kind': 'direct'}, {'company_id': 'other', 'kind': 'inferred'}]
        event = {'event_id': 'event-1', 'kind': 'unmatched', 'recorded_at': now.isoformat(),
                 'analysis_company_ids': ['company', 'other'], 'call': None}
        with (closing(Archive(self.root / 'publications').db) as db,
              EventArchive(self.root / 'events') as events):
            # Real archive schemas, with saved evidence from a rejected review.
            with transaction(db), transaction(events.db):
                for publication, bindings in ((linked, links), (unlinked, [])):
                    key = publication.revision_key()
                    record = json.dumps(publication.record())
                    db.exec_driver_sql("INSERT INTO revisions VALUES (%s, %s, 0, 'pending', NULL)", (key, record))
                    events.db.exec_driver_sql('INSERT INTO event_revisions VALUES (%s, %s, %s)',
                                      (key, record, json.dumps(bindings)))
                    details = event | {'call': {'usage': {'input_tokens': 9, 'output_tokens': 1}}} if bindings else event
                    events.db.exec_driver_sql('INSERT INTO event_decisions (revision, details) VALUES (%s, %s)',
                                      (key, json.dumps(details)))
        archive = Archive(self.root / 'publications')
        with closing(archive.db):
            archive.initialize_runtime()
            archive.save_result({'revision': revision, 'stage': 'agent', 'status': 'rejected', 'decision_id': 1,
                                 'critic_status': 'rejected'})
            archive.save_result({'revision': unlinked.revision_key(), 'stage': 'event', 'status': 'skipped',
                                  'reason': 'no_company_link'})
        directory = self.root / 'decisions' / revision
        agent = directory / TEAM_DIRECTORY
        agent.mkdir(parents=True)
        replace_json(directory / 'instrument.json', {
            'at': earlier.isoformat(), 'status': 'completed', 'requested_model': 'typesafe/jev-1.14',
            'selected': {'ticker': 'ABCZ6', 'company_id': 'company', 'contract_id': 'future'},
            'metadata': {'usage': {'input_tokens': 40, 'output_tokens': 10}},
        })
        replace_json(directory / 'runtime.json', {'session': 'private-session-path', 'api_key': 'private-key'})
        replace_json(agent / 'trace.json', {'calls': [
            {'id': '1', 'kind': 'analyst', 'started_at': now.isoformat(), 'status': 'completed', 'handoff_to': 'critic',
             'usage': {'input_tokens': 12, 'output_tokens': 8, 'total_tokens': 20},
             'output': {'reason': 'Полный ответ аналитика. api_hash = "private-hash-in-text"',
                        'api_key': 'private-key-in-output'}},
            {'id': '2', 'kind': 'critic', 'started_at': (now + timedelta(seconds=1)).isoformat(), 'status': 'completed',
             'usage': {'input_tokens': 10, 'output_tokens': 0},
             'output': {'approved': False, 'objections': ['Нет подтверждения']}},
        ]})
        return revision, unlinked.revision_key(), agent

    def test_processing_history_lists_saved_company_bindings_and_paginates(self) -> None:
        path = '/api/queue/history'
        headers = {'X-Operator-Session': self.session}
        self.assertEqual(self.request('GET', path)[0], 403)
        self.assertEqual(json.loads(self.request('GET', path, **headers)[1]), {'items': [], 'next': None})
        linked, unlinked, _ = self.save_news()
        with Archive(self.root / 'publications') as archive:
            archive.enqueue_test('Ожидает обработки')
            active = archive.enqueue_test('В обработке').revision_key()
            archive.save_result({'revision': active, 'status': 'processing'})
            removed = archive.enqueue_test('Удалена из очереди').revision_key()
            self.assertTrue(RevisionQueue(archive).cancel(removed))
            with patch('news_futures.storage.publications.utc_now', return_value=utc_now() + timedelta(seconds=1)):
                for index in range(49):
                    revision = archive.enqueue_test(f'Тестовый контекст {index}').revision_key()
                    archive.save_result({'revision': revision, 'status': 'context_only'})
        status, body = self.request('GET', path, **headers)
        self.assertEqual(status, 200)
        page = json.loads(body)
        self.assertEqual(len(page['items']), 50)
        self.assertEqual(page['items'][0]['text'], 'Тестовый контекст 48')
        self.assertEqual((page['items'][-1]['revision'], page['items'][-1]['companies']), (unlinked, []))
        self.assertIsNotNone(page['next'])
        older = json.loads(self.request('GET', f"{path}?before={page['next']}", **headers)[1])
        self.assertEqual([item['revision'] for item in older['items']], [linked])
        self.assertEqual(older['items'][0]['companies'], [
            {'id': 'company', 'name': 'Компания А', 'kind': 'direct'},
            {'id': 'other', 'name': 'Компания Б', 'kind': 'inferred'},
        ])
        self.assertIsNone(older['next'])

    def test_decisions_include_telegram_posts_before_and_after_processing(self) -> None:
        revision, unlinked, _ = self.save_news()
        source, now = 'telegram:42', utc_now()
        pending = Publication(source, '3', 'https://t.me/source/3', 'Свежий пост', now, now)
        archived = Publication(source, '4', 'https://t.me/source/4', 'Начальная история', now, now)
        archive = Archive(self.root / 'publications')
        with closing(archive.db):
            archive.save_batch(source, 1, [archived], historical=True)
            archive.save_batch(source, 2, [pending])
            for status in ('pending', 'failed'):
                if status == 'failed':
                    archive.save_result({'revision': pending.revision_key(), 'status': status,
                                          'reason': 'event_model_error'})
                code, body = self.request('GET', '/api/news', **{'X-Operator-Session': self.session})
                self.assertEqual(code, 200)
                news = json.loads(body)
                self.assertNotIn('recent_telegram', news)
                self.assertEqual(len(news['decisions']), 3)
                rows = {row['revision']: row for row in news['decisions']}
                self.assertEqual(rows[pending.revision_key()]['status'], status)
                self.assertEqual(rows[unlinked]['status'], 'skipped')
                self.assertEqual(rows[unlinked]['reason'], 'no_company_link')
                self.assertEqual(rows[revision]['status'], 'rejected')
                code, body = self.request('GET', '/api/trace?revision=' + pending.revision_key(),
                                          **{'X-Operator-Session': self.session})
                self.assertEqual(code, 200)
                trace = json.loads(body)
                self.assertEqual(trace['status'], status)
                self.assertEqual(trace['steps'][0]['kind'], 'publication')

    def test_expired_routing_does_not_leave_a_processing_step(self) -> None:
        now = utc_now()
        source = 'telegram:42'
        publication = Publication(source, '1', 'https://t.me/source/1', 'Тестовая новость', now, now)
        revision = publication.revision_key()
        route = self.root / 'decisions' / revision / 'route'
        route.mkdir(parents=True)
        replace_json(route / 'category.json', {'status': 'completed', 'at': now.isoformat(),
                                               'candidates': ['company']})
        archive = Archive(self.root / 'publications')
        with closing(archive.db):
            archive.initialize_runtime()
            archive.save_batch(source, 1, [publication])
            result = {'revision': revision, 'stage': 'route', 'at': now.isoformat()}
            for status, steps in (
                ('processing', ['publication', '0/route-category', 'outcome', '0/route']),
                ('skipped', ['publication', '0/route-category', 'outcome']),
            ):
                archive.save_result(result | {'status': status, 'reason': 'signal_deadline' if status == 'skipped' else None})
                code, body = self.request('GET', '/api/trace?revision=' + revision,
                                          **{'X-Operator-Session': self.session})
                self.assertEqual(code, 200)
                trace = json.loads(body)
                self.assertEqual([step['id'] for step in trace['steps']], steps)

    def test_only_saved_bindings_reach_the_company_and_decision_views(self) -> None:
        revision, unlinked, _ = self.save_news()
        session = {'X-Operator-Session': self.session}
        self.assertEqual(self.request('GET', '/api/news')[0], 403)
        for company, kind in (('company', 'direct'), ('other', 'inferred')):
            code, body = self.request('GET', '/api/news?company=' + company, **session)
            self.assertEqual(code, 200)
            news = json.loads(body)
            self.assertEqual([row['revision'] for row in news['decisions']], [revision])
            self.assertEqual(news['publications'][0]['binding']['kind'], kind)
            self.assertEqual(news['publications'][1]['revision'], unlinked)
            self.assertFalse(news['publications'][1]['has_trace'])
            self.assertIn('future', news['decisions'][0]['contracts'])
        code, body = self.request('GET', '/api/trace?revision=' + unlinked, **session)
        self.assertEqual(code, 200)
        trace = json.loads(body)
        self.assertEqual(trace['status'], 'skipped')
        self.assertEqual(trace['reason'], 'no_company_link')
        self.assertEqual([step['id'] for step in trace['steps']], ['publication', 'event', 'outcome'])
        self.assertIsNone(trace['usage'])
        self.assertEqual(self.request('GET', '/api/trace?revision=../runtime.json', **session)[0], 404)
        code, body = self.request('GET', '/api/trace?revision=' + revision, **session)
        self.assertEqual(code, 200)
        trace = json.loads(body)
        self.assertEqual(trace['status'], 'rejected')
        self.assertEqual(trace['usage'], {'input': 71, 'output': 19, 'total': 90, 'partial': False})
        measures = {step['id']: step['usage']['total'] for step in trace['steps'] if step['usage'] is not None}
        self.assertEqual(measures, {'event': 10, 'instrument': 50, '0/agent/1': 20, '0/agent/2': 10})
        self.assertIn('Нет подтверждения', body)
        self.assertIn('Полный ответ аналитика', body)
        self.assertNotIn('private-', body)

    @unittest.skipUnless(os.environ.get('OPERATOR_TEST_CHROME'), 'Set OPERATOR_TEST_CHROME to a Chromium executable')
    def test_ticker_to_rejected_trace_keeps_expansion_and_scroll_during_refresh(self) -> None:
        self.mock_market()
        revision, unlinked, agent = self.save_news()
        with database_connect(self.root / 'events') as db, transaction(db):
            saved = db.exec_driver_sql('SELECT details FROM event_decisions WHERE revision = %s', (unlinked,)).mappings().fetchone()
            candidates = [{'event_id': f'candidate-{index}'} for index in range(8)]
            assert saved is not None
            event = json.loads(saved['details']) | {
                'kind': 'model_error',
                'search': {'events_examined': 19, 'events_ranked': 17, 'candidates': candidates},
                'call': {'error': 'OpenAITimeoutError', 'input': {'candidates': candidates},
                         'settings': {'aggregator': 'groq', 'model': 'openai/gpt-oss-20b', 'timeout_ms': 60000}},
            }
            db.exec_driver_sql('UPDATE event_decisions SET details = %s WHERE revision = %s', (json.dumps(event), unlinked))
        archive = Archive(self.root / 'publications')
        with closing(archive.db):
            archive.save_result({'revision': unlinked, 'stage': 'event', 'status': 'failed',
                                  'reason': 'event_model_error'})
        decision_dir = self.root / 'decisions' / unlinked
        interrupted = decision_dir / 'route-interrupted-test'
        completed = decision_dir / 'route'
        interrupted.mkdir(parents=True)
        completed.mkdir()
        replace_json(interrupted / 'catalog.json', {'example-id': {'names': ['Технический каталог']}})
        replace_json(interrupted / 'batch-001.json', {'company_ids': ['example-id'], 'answers': {}, 'error': None,
                                                     'usage': {'input_tokens': 100, 'output_tokens': 20}})
        replace_json(interrupted / 'batch-002.json', {'company_ids': ['another-id'], 'error': 'http_502'})
        replace_json(interrupted / 'trace.json', {'status': 'failed', 'error': 'http_502', 'links': None,
                                                  'actual_model': 'parallel/decisions-fast-20261106'})
        replace_json(completed / 'category.json', {
            'status': 'completed', 'categories': {'financial': 'Финансы'}, 'selected': ['financial'],
            'candidates': ['company'], 'usage': {'input_tokens': 25, 'output_tokens': 5},
        })
        replace_json(completed / 'trace.json', {'status': 'completed', 'links': []})
        catalog = self.root / 'catalog.json'
        replace_json(catalog, {'operations': {'catalog': {'availability': 'available', 'data': [{
            'company_id': 'company', 'company_name': 'Компания А', 'ticker': 'ABC', 'share_id': 'share',
        }]}}})
        settings = RuntimeSettings(data_dir=self.root, catalog=catalog, account_id='account')
        worker = self.operator.worker
        worker.preferences = Preferences(settings, ['example'], worker.controls_state)
        profile = self.root / 'chromium'
        with subprocess.Popen([
            os.environ['OPERATOR_TEST_CHROME'], '--headless', '--remote-debugging-port=0',
            f'--user-data-dir={profile}', '--no-first-run', '--disable-background-networking', 'about:blank',
        ], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as browser:
            try:
                self.exercise_browser(profile, revision, unlinked, agent)
            finally:
                if browser.poll() is None:
                    browser.terminate()

    def exercise_browser(self, profile: Path, revision: str, unlinked: str, agent: Path) -> None:
        def until(check: Callable[[], object]) -> None:
            deadline = time.monotonic() + 8
            while not check():
                if time.monotonic() > deadline:
                    self.fail('Timed out: ' + repr(check))
                time.sleep(0.05)

        port_file = profile / 'DevToolsActivePort'
        until(port_file.is_file)
        port = port_file.read_text().splitlines()[0]
        with urlopen(f'http://127.0.0.1:{port}/json/list', timeout=3) as response:
            tab = next(target for target in json.load(response) if target['type'] == 'page')
        with connect(tab['webSocketDebuggerUrl'], open_timeout=3) as socket:
            sequence = 0

            def cdp(method: str, **params: object) -> dict[str, Any]:
                nonlocal sequence
                sequence += 1
                socket.send(json.dumps({'id': sequence, 'method': method, 'params': params}))
                while True:
                    response = json.loads(socket.recv(timeout=5))
                    if response.get('id') == sequence:
                        self.assertNotIn('error', response)
                        return dict(response.get('result', {}))

            def evaluate(expression: str) -> Any:
                result = cdp('Runtime.evaluate', expression=expression, returnByValue=True)
                self.assertNotIn('exceptionDetails', result)
                return result['result'].get('value')

            def expect(expression: str) -> None:
                try:
                    until(lambda: evaluate(expression))
                except AssertionError as error:
                    raise AssertionError(f'{expression}: {evaluate("document.body.innerText")!r}') from error

            def search(ticker: str) -> None:
                evaluate('location.hash = "#tickers"')
                expect('document.querySelector("#ticker-form button")?.disabled === false')
                evaluate(f'document.querySelector("#ticker-search").value = {json.dumps(ticker)};'
                         'document.querySelector("#ticker-form").requestSubmit()')

            self.exercise_overview(cdp, evaluate, expect, revision, unlinked)
            self.exercise_ticker_search(search, evaluate, expect)
            self.exercise_decisions(evaluate, expect, revision)
            self.exercise_trace_refresh(cdp, evaluate, expect, revision, agent)
            self.exercise_settings(evaluate, expect, until)
            self.exercise_testing_and_queue(evaluate, expect)
            self.exercise_position_controls(evaluate, expect)

    def exercise_overview(
        self, cdp: Callable[..., dict[str, Any]], evaluate: Callable[[str], Any],
        expect: Callable[[str], None], revision: str, unlinked: str,
    ) -> None:
        cdp('Emulation.setDeviceMetricsOverride', width=1440, height=1024, deviceScaleFactor=1, mobile=False)
        cdp('Page.navigate', url=self.origin)
        expect('Array.from(document.querySelectorAll(".metric")).some(tile => '
               'tile.innerText.includes("Баланс счёта") && /123\\s456,78\\s₽/.test(tile.innerText))')
        expect('document.querySelectorAll("#recent a").length === 2')
        expect(f'document.querySelector("#recent a[href^=\'#trace/{unlinked}\']")?.innerText.includes("Ошибка")')
        expect(f'document.querySelector("#recent a[href^=\'#trace/{revision}\']")?.innerText.includes("Отклонено")')
        evaluate(f'document.querySelector("#recent a[href^=\'#trace/{unlinked}\']").click()')
        expect(f'location.hash.startsWith("#trace/{unlinked}") && '
               'document.querySelector("#trace-steps")?.innerText.includes("Сопоставление события")')
        expect('document.querySelector(".trace-token-summary")?.textContent.includes('
               '"150 · вход 125 · выход 25 · частичный подсчёт")')
        event_step = 'document.querySelector(\'[data-id="event"]\')'
        evaluate(f'{event_step}.querySelector("summary").click()')
        counts = f'Array.from({event_step}.querySelectorAll(".facts dd")).slice(0,3).map(x => x.innerText)'
        expect(f'{event_step}.innerText.includes("Сервис модели не ответил") && '
               f'{event_step}.innerText.includes("Groq") && {event_step}.innerText.includes("60 с") && '
               f'{counts}.join(",") === "19,17,8" && '
               f'!{event_step}.querySelector("pre") && '
               f'{event_step}.querySelector(".step-tokens").textContent.includes("нет данных")')
        evaluate(f'{event_step}.querySelector(".trace-technical summary").click()')
        expect(f'{event_step}.querySelector("pre")?.innerText.includes("candidate-0")')
        category = 'document.querySelector(\'[data-id="0/route-category"]\')'
        evaluate(f'{category}.querySelector("summary").click()')
        expect(f'{category}.innerText.includes("Категория новости") && {category}.innerText.includes("Финансы")')
        failed_route = 'document.querySelector(\'[data-id="0/route-interrupted-test"]\')'
        evaluate(f'{failed_route}.querySelector("summary").click()')
        expect(f'{failed_route}.innerText.includes("HTTP 502") && '
               f'{failed_route}.innerText.includes("1 из 2 отправленных") && '
               f'{failed_route}.querySelector(".step-tokens").textContent.includes("120 · вход 100 · выход 20") && '
               f'!{failed_route}.innerText.includes("Связей с компаниями не найдено") && '
               f'!{failed_route}.querySelector("pre")')
        evaluate(f'{failed_route}.querySelector(".trace-technical summary").click()')
        expect(f'{failed_route}.querySelector("pre")?.innerText.includes("Технический каталог")')
        empty_route = 'document.querySelector(\'[data-id="0/route"]\')'
        evaluate(f'{empty_route}.querySelector("summary").click()')
        expect(f'{empty_route}.innerText.includes("Связей с компаниями не найдено")')
        evaluate('document.querySelector(".detail-nav a").click()')
        expect('document.querySelector("#recent a") !== null')
        expect('!document.querySelector("#recent-telegram")')
        expect('window.innerWidth === 1440 && document.documentElement.scrollWidth === document.documentElement.clientWidth')
        cdp('Emulation.setDeviceMetricsOverride', width=375, height=720, deviceScaleFactor=1, mobile=False)
        expect('window.innerWidth === 375 && document.querySelectorAll("nav a").length === 7 && '
               'document.documentElement.scrollWidth === document.documentElement.clientWidth')

    def exercise_ticker_search(
        self, search: Callable[[str], None], evaluate: Callable[[str], Any], expect: Callable[[str], None],
    ) -> None:
        search('xyz')
        expect('document.querySelector("#company-name")?.textContent === "Компания Б"')
        evaluate('document.querySelector("#company-events details").open = true')
        expect('document.querySelector("#company-events").innerText.includes("Гипотеза")')
        expect('document.querySelector("#company-events").innerText.includes("Материал того же события") && '
               'document.querySelectorAll("#company-events a[href^=\'#trace/\']").length === 1')
        search('abc')
        expect('document.querySelector("#company-name")?.textContent === "Компания А"')
        expect('document.querySelector("#company-events").innerText.includes("Прямая связь")')
        search('abcz5')
        expect('document.body.innerText.includes("Среди активных фьючерсов совпадений нет.")')
        search('abcz6')
        expect('document.querySelector("#company-contract")?.value === "future"')
        expect('document.querySelector("#active-tickers")?.innerText.includes("123,45 п.") && '
               'document.querySelector("#active-tickers")?.innerText.includes("Экспирация")')

    def exercise_decisions(
        self, evaluate: Callable[[str], Any], expect: Callable[[str], None], revision: str,
    ) -> None:
        evaluate('location.hash = "#decisions"')
        expect('document.querySelectorAll("#decisions a").length === 2')
        for name, value in (('company', 'company'), ('contract', 'future'), ('result', 'rejected')):
            evaluate(f'{{ const field = document.getElementById("decision-{name}"); field.value = "{value}";'
                     'field.dispatchEvent(new Event("change", {bubbles:true})); }')
        expect('document.querySelectorAll("#decisions a").length === 1')
        def set_date(value: str) -> None:
            evaluate('((field) => { Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value").set'
                     f'.call(field, "{value}"); field.dispatchEvent(new Event("input", {{bubbles:true}})); }})'
                     '(document.querySelector("#decision-from"))')

        set_date('2099-01-01')
        expect('document.querySelectorAll("#decisions a").length === 0')
        set_date('')
        expect('document.querySelectorAll("#decisions a").length === 1')
        evaluate('document.querySelector("#decisions a").click()')
        expect(f'location.hash.startsWith("#trace/{revision}") && document.querySelector("#trace-steps")'
               '?.innerText.includes("Критик")')

    def exercise_trace_refresh(
        self, cdp: Callable[..., dict[str, Any]], evaluate: Callable[[str], Any],
        expect: Callable[[str], None], revision: str, agent: Path,
    ) -> None:
        graph_history = 'document.querySelector("#trace-node-history")'
        expect('document.querySelector(".decision-card")?.innerText.includes("Компания А")')
        evaluate('document.querySelector(".decision-card button[aria-label^=Итог]").click()')
        expect('document.activeElement.closest("#trace-steps [data-id=outcome] details[open]") !== null')
        evaluate('document.querySelector("[data-node=instrument]").click()')
        expect(f'{graph_history}.innerText.includes("ABCZ6") && '
               f'{graph_history}.innerText.includes("typesafe/jev-1.14")')
        evaluate('document.querySelector("[data-node=analyst]").click()')
        expect(f'{graph_history}.querySelectorAll(".step").length === 1 && '
               f'{graph_history}.innerText.includes("Полный ответ аналитика") && '
               f'{graph_history}.querySelector(".step-tokens").textContent.includes("20 · вход 12 · выход 8") && '
               f'!{graph_history}.innerText.includes("private-key-in-output")')
        evaluate('document.querySelector("#trace-steps details").open = true; window.scrollTo(0, 550)')
        expect('window.scrollY === 550 && !document.querySelector("#trace-steps img")')
        expect('document.querySelector("#trace-steps a[href=\'https://t.me/source/1\']") !== null')
        trace_path = agent / 'trace.json'
        trace = json.loads(trace_path.read_bytes())
        trace['calls'].append({'id': '3', 'kind': 'analyst', 'status': 'completed',
                               'output': {'reason': 'Аналитик уточнил вывод.'}, 'started_at': utc_now().isoformat()})
        replace_json(trace_path, trace)
        expect('document.querySelector("#trace-steps").innerText.includes("Аналитик")')
        expect(f'{graph_history}.querySelectorAll(".step").length === 2 && '
               'document.querySelector("[data-node=analyst]").getAttribute("aria-pressed") === "true"')
        expect('window.scrollY === 550 && document.querySelector("#trace-steps details").open')
        expect('document.documentElement.scrollWidth === document.documentElement.clientWidth')
        replace_json(agent / 'trace.json', {'calls': [
            {'id': '1', 'kind': 'coordinator', 'status': 'completed',
             'handoff_to': 'analyst', 'started_at': utc_now().isoformat()},
            {'id': '2', 'kind': 'tool_selection', 'status': 'completed',
             'output': {'tool': 'get_company_news'}, 'actual_model': 'typesafe/jev-1.14',
             'started_at': utc_now().isoformat()},
            {'id': '3', 'kind': 'get_company_news', 'status': 'completed', 'tool': 'get_company_news',
             'tool_call_id': 'news-request',
             'arguments': {'company_id': 'company'},
             'output': {'news': []}, 'started_at': utc_now().isoformat()},
            {'id': '4', 'kind': 'analyst', 'status': 'completed', 'handoff_to': 'critic',
             'output': {'reason': 'Аналитик проверил прогноз.'}, 'started_at': utc_now().isoformat()},
            {'id': '5', 'kind': 'critic', 'status': 'completed',
             'output': {'approved': True}, 'started_at': utc_now().isoformat()},
        ]})
        archive = Archive(self.root / 'publications')
        with closing(archive.db):
            archive.save_result({'revision': revision, 'stage': 'agent', 'status': 'candidate',
                                  'critic_status': 'approved'})
        expect('document.querySelector(".agent-trace-summary")?.innerText.includes("Одобрено")')
        evaluate('document.querySelector("[data-id=\'0/agent/1\'] details").open = true')
        expect('document.querySelector("[data-id=\'0/agent/1\']").innerText.includes("Аналитику")')
        evaluate('document.querySelector("[data-node=tool_selection]").click()')
        expect(f'{graph_history}.innerText.includes("Выбор инструмента") && '
               f'{graph_history}.innerText.includes("typesafe/jev-1.14")')
        evaluate('document.querySelector("[data-id=\'0/agent/4\'] details").open = true')
        expect('document.querySelector("[data-id=\'0/agent/4\']").innerText.includes("Аналитик проверил прогноз.")')
        expect('document.querySelector(".trace-edge.tool") !== null && '
               'document.querySelector(".trace-edge.handoff") !== null && '
               'document.documentElement.scrollWidth === document.documentElement.clientWidth')
        evaluate('document.querySelector("[data-node=get_company_news]").focus()')
        expect('document.activeElement?.dataset.node === "get_company_news"')
        cdp('Input.dispatchKeyEvent', type='keyDown', key='Enter', code='Enter', text='\r',
            unmodifiedText='\r', windowsVirtualKeyCode=13)
        cdp('Input.dispatchKeyEvent', type='keyUp', key='Enter', code='Enter', windowsVirtualKeyCode=13)
        expect(f'{graph_history}.innerText.includes("Публикаций найдено") && '
               f'{graph_history}.innerText.includes("Выбор инструмента → Поиск новостей компании")')
        cdp('Emulation.setDeviceMetricsOverride', width=1440, height=900, deviceScaleFactor=1, mobile=False)
        evaluate('document.querySelector("[data-node=critic]").click()')
        expect(f'{graph_history}.innerText.includes("Аналитик → Критик") && '
               'document.documentElement.scrollWidth === document.documentElement.clientWidth')

    def exercise_settings(
        self, evaluate: Callable[[str], Any], expect: Callable[[str], None], until: Callable[[Callable[[], object]], None],
    ) -> None:
        evaluate('location.hash = "#trades"')
        expect('document.body.innerText.includes("В журнале пока нет торговых циклов.")')
        evaluate('location.hash = "#settings"')
        expect('document.querySelector("textarea[rows=\'5\']")?.value === "example"')
        evaluate('((field) => { Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value").set'
                 '.call(field, "another"); field.dispatchEvent(new Event("input", {bubbles:true})); })'
                 '(document.querySelector("textarea[rows=\'5\']"))')
        evaluate('document.querySelector(".save-bar .primary").click()')
        expect('document.body.innerText.includes("Для применения перезапустите обработчик.")')
        expect('document.querySelector("#chat-aggregator").value === "openrouter" && '
               'document.querySelector(".save-bar .primary").disabled')
        evaluate('((field) => { field.value = "sandbox"; field.dispatchEvent(new Event("change", {bubbles:true})); })'
                 '(document.querySelector("select:has(option[value=sandbox])"))')
        expect('!document.querySelector("#analysis-strategy") && '
               '!document.querySelector(".save-bar .primary").disabled')
        evaluate('((field) => { field.value = "observation"; field.dispatchEvent(new Event("change", {bubbles:true})); })'
                 '(document.querySelector("select:has(option[value=sandbox])"))')
        evaluate('((field) => { field.value = "groq"; field.dispatchEvent(new Event("change", {bubbles:true})); })'
                 '(document.querySelector("#chat-aggregator"))')
        expect('Array.from(document.querySelectorAll("label.field")).some(field => '
               'field.innerText.trim() === "Аналитик" && '
               'field.querySelector("input")?.value === "openai/gpt-oss-120b")')
        with patch('news_futures.api.settings.load_token', return_value='test-key'):
            evaluate('document.querySelector(".save-bar .primary").click()')
            until(lambda: self.operator.worker.controls_state.saved().get('aggregator') == 'groq')
            expect('document.querySelector(".save-bar .primary").disabled && '
                   'document.querySelector("#chat-aggregator").value === "groq"')
        worker = self.operator.worker
        saved = worker.controls_state.saved()
        worker._update(json.dumps({'aggregator': 'groq', 'models': saved['groq_models'],
                                   'routing': {'model': saved['groq_models']['decisions'], 'transport': 'chat'}}).encode(), '')
        expect('Array.from(document.querySelectorAll(".facts dt")).some(term => '
               'term.textContent === "Провайдер моделей" && term.nextElementSibling.textContent === "Groq")')
        expect('!document.querySelector("#routing-transport") && '
               'document.querySelector("#routing-model").value === "openai/gpt-oss-120b" && '
               'document.body.innerText.includes("Groq Chat Completions")')
        evaluate('((field) => { field.value = "openrouter"; field.dispatchEvent(new Event("change", {bubbles:true})); })'
                 '(document.querySelector("#chat-aggregator"))')
        expect('document.querySelector("#routing-transport").value === "decisions"')
        evaluate('((field) => { field.value = "chat"; field.dispatchEvent(new Event("change", {bubbles:true})); })'
                 '(document.querySelector("#routing-transport"))')
        evaluate('((field) => { Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value").set'
                 '.call(field, "test/route:free"); field.dispatchEvent(new Event("input", {bubbles:true})); })'
                 '(document.querySelector("#routing-model"))')
        with patch('news_futures.api.settings.load_token', return_value='test-key'):
            evaluate('document.querySelector(".save-bar .primary").click()')
            until(lambda: worker.controls_state.saved().get('routing') == {'model': 'test/route:free', 'transport': 'chat'})
        expect('document.querySelector(".save-bar .primary").disabled && '
               'document.querySelector("#routing-model").value === "test/route:free"')

    def exercise_testing_and_queue(
        self, evaluate: Callable[[str], Any], expect: Callable[[str], None],
    ) -> None:
        evaluate('location.hash = "#testing"')
        expect('document.querySelector("#test-news-text") !== null')
        evaluate('((field) => { Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value").set'
                 '.call(field, "Тестовая новость из браузера"); field.dispatchEvent(new Event("input", {bubbles:true})); })'
                 '(document.querySelector("#test-news-text"))')
        evaluate('document.querySelector("#test-news-text").form.querySelector("button").click()')
        expect('document.querySelector("#test-news-list a")?.innerText.includes("Тестовая новость из браузера")')
        evaluate('document.querySelector("#test-news-list a").click()')
        expect('document.querySelector(".detail-nav a")?.getAttribute("href") === "#testing" && '
               'document.querySelector(".agent-trace-summary")?.innerText.includes("Тестовая новость")')
        evaluate('location.hash = "#queue"')
        slots = 'document.querySelector("input[name=slots]")'
        expect(f'{slots}?.value === "1"')
        evaluate(f'{slots}.value = "3"; {slots}.form.requestSubmit()')
        expect(f'{slots}.defaultValue === "3"')
        pause_button = 'Array.from(document.querySelectorAll(".panel-heading button")).find(b => b.textContent.includes("обработку"))'
        expect(f'{pause_button}?.disabled === false')
        evaluate(f'{pause_button}.click()')
        expect(f'{pause_button}?.textContent.includes("Продолжить") && !{pause_button}.disabled')
        evaluate(f'{pause_button}.click()')
        expect(f'{pause_button}?.textContent.includes("Приостановить")')
        queue_item = 'Array.from(document.querySelectorAll(".queue-list li")).find(item => item.innerText.includes("Тестовая новость из браузера"))'
        expect(f'{queue_item}?.querySelector("button")?.disabled === false')
        expect(f'{queue_item}.querySelector("details").open === false')
        evaluate(f'{queue_item}.querySelector("summary").click()')
        expect(f'{queue_item}.querySelector(".queue-text").innerText.includes("Тестовая новость из браузера")')
        evaluate(f'{queue_item}.querySelector("summary").click()')
        expect(f'{queue_item}.querySelector("details").open === false')
        evaluate(f'{queue_item}.querySelector("button").click()')
        expect(f'!({queue_item}) && document.body.innerText.includes("Новость удалена из очереди")')
        evaluate('document.querySelector(".queue-nav a:last-child").click()')
        expect('document.querySelector(".queue-nav [aria-current]").getAttribute("href") === "#queue/history"')
        history_item = 'Array.from(document.querySelectorAll(".queue-list li")).find(item => item.innerText.includes("Компания А"))'
        expect(f'{history_item}?.innerText.includes("Компания Б · Гипотеза") && '
               'document.querySelector(".queue-list").innerText.includes("Нет сохранённой привязки к компании")')
        expect(f'{history_item}.querySelector("details").open === false && '
               f'{history_item}.querySelector(".queue-preview").textContent.length < 170')
        evaluate(f'{history_item}.querySelector("summary").click()')
        expect(f'{history_item}.querySelector(".queue-text").innerText.length > 1000 && '
               f'{history_item}.querySelector(".queue-text img") === null')

    def exercise_position_controls(
        self, evaluate: Callable[[str], Any], expect: Callable[[str], None],
    ) -> None:
        worker = self.operator.worker
        evaluate('location.hash = "#overview"')
        expect('Array.from(document.querySelectorAll(".hero button")).some(button => '
               'button.innerText === "Пауза новых входов" && !button.disabled)')
        evaluate('Array.from(document.querySelectorAll(".hero button")).find(button => '
                 'button.innerText === "Пауза новых входов").click()')
        expect('document.querySelector(".status-strip").innerText.includes("Входы на паузе")')
        archive = Archive(self.root / 'publications')
        with worker.lock, closing(archive.db), transaction(archive.db):
            worker.state = 'running'
            worker.run_id = 'browser-test'
            worker.profile = self.profile | {'mode': 'sandbox'}
            archive.db.exec_driver_sql('INSERT INTO runtime_status VALUES (1, %s) ON CONFLICT (id) DO UPDATE SET data = excluded.data', (json.dumps(
                worker.profile | {'run_id': worker.run_id, 'broker': 'connected', 'confirmed': True,
                                  'last_confirmed': {'checked_at': utc_now().isoformat(),
                                                     'position': {'id': uuid4().hex, 'contract_id': 'future',
                                                                  'side': 'short', 'quantity': 2},
                                                     'protection': {'status': 'confirmed'}}},
            ),))
        expect('document.querySelector(".card-actions button")?.disabled === false')
        evaluate('document.querySelector(".card-actions button").click()')
        expect('document.querySelector("dialog").open && document.querySelector("dialog").innerText.includes("2 лот.")'
               ' && document.querySelector("dialog").innerText.includes("Шорт")')
        evaluate('document.querySelector("dialog .destructive").click()')
        expect('document.body.innerText.includes("Запрос принят.") && '
               'document.body.innerText.includes("Ожидает сверки")')

    @unittest.skipUnless(sys.platform == 'win32', 'Windows file sharing')
    def test_saved_artifact_is_replaced_after_a_concurrent_windows_read(self) -> None:
        path = self.root / 'artifact.json'
        replace_json(path, {'status': 'processing'})
        with path.open('rb') as reader, patch('news_futures.common.artifacts.sleep', side_effect=lambda _: reader.close()):
            replace_json(path, {'status': 'completed'})
        self.assertEqual(json.loads(path.read_bytes()), {'status': 'completed'})
