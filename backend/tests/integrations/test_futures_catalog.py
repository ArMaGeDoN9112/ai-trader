from datetime import timedelta
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import httpx

from news_futures.brokers.futures_catalog import CategorySettings, FuturesCatalogClient, group_futures, save_catalog
from news_futures.cli import main
from news_futures.common.paths import FUTURES_CATEGORIES
from news_futures.dataflows.publications import utc_now
from news_futures.brokers.tbank import SANDBOX_REST, restrict_to_reads


class FuturesCatalogTest(unittest.TestCase):
    def test_groups_available_contracts_and_replaces_the_snapshot(self) -> None:
        def contract(ticker: str, base: str, kind: str, position_uid: str = '',
                     available: bool = True) -> dict[str, object]:
            return {'uid': ticker, 'ticker': ticker, 'name': ticker, 'classCode': 'SPBFUT',
                    'assetType': kind, 'basicAsset': base, 'basicAssetPositionUid': position_uid,
                    'expirationDate': '2026-12-17T00:00:00Z', 'lastTradeDate': '2026-12-16T21:00:00Z',
                    'apiTradeAvailableFlag': available}

        futures = [
            contract('SRZ6', 'SBER', 'TYPE_SECURITY', 'ordinary'),
            contract('SRU6', 'Сбер', 'TYPE_SECURITY', 'ordinary', False),
            contract('SBPZ6', 'SBERP', 'TYPE_SECURITY', 'preferred'),
            contract('OGZ6', 'Индекс нефти и газа', 'TYPE_INDEX'),
            contract('BTF', 'BTCUSDT', 'TYPE_INDEX'),
            contract('SBERF', 'Фиксинг SBER', 'TYPE_INDEX'),
            contract('EXZ6', 'Новый товар', 'TYPE_COMMODITY'),
            contract('OLD', 'Старый товар', 'TYPE_COMMODITY', available=False),
        ]
        shares = [{'ticker': ticker, 'positionUid': uid, 'sector': 'financial'}
                  for ticker, uid in [('SBER', 'ordinary'), ('SBERP', 'preferred')]]
        listings = {'Futures': futures, 'Shares': shares}
        requests = []

        def respond(request: httpx.Request) -> httpx.Response:
            method = str(request.url).removeprefix(f'{SANDBOX_REST}InstrumentsService/')
            requests.append(method)
            self.assertEqual(request.content, b'{"instrumentStatus":"INSTRUMENT_STATUS_ALL"}')
            return httpx.Response(200, json={'instruments': listings[method]})

        with httpx.Client(transport=httpx.MockTransport(respond), event_hooks={'request': [restrict_to_reads]}) as client:
            catalog = FuturesCatalogClient(client).fetch()
        self.assertEqual(requests, ['Futures', 'Shares'])
        assets = {group['name']: group for group in catalog['assets']}
        self.assertEqual([item['ticker'] for item in assets['SBER']['contracts']], ['SRZ6'])
        self.assertNotIn('Старый товар', assets)
        self.assertEqual(assets['SBER']['categories'], ['financial'])
        self.assertEqual(assets['SBERP']['underlying_position_uid'], 'preferred')
        self.assertEqual(assets['Индекс нефти и газа']['categories'], ['index', 'oil_gas'])
        self.assertEqual(assets['BTCUSDT']['categories'], ['crypto'])
        self.assertEqual(assets['Фиксинг SBER']['categories'], ['financial'])
        self.assertEqual(assets['Новый товар']['categories'], ['unclassified'])

        with TemporaryDirectory() as temporary:
            output = Path(temporary) / 'catalog'
            with (patch('news_futures.brokers.tbank.sandbox_client', return_value=httpx.Client(
                    transport=httpx.MockTransport(respond), event_hooks={'request': [restrict_to_reads]})),
                  patch('sys.argv', ['news_futures', 'futures-catalog', str(output)]),
                  patch('builtins.print') as printed):
                self.assertEqual(main(), 0)
            summary = json.loads(printed.call_args.args[0])
            self.assertEqual(summary, {'assets': 6, 'contracts': 6, 'api_trade_available': 6,
                                       'report': str(output / 'groups.md')})
            self.assertNotIn('SRU6', (output / 'catalog.json').read_text(encoding='utf-8'))
            report = (output / 'groups.md').read_text(encoding='utf-8')
            self.assertIn('| SBER | `SRZ6` | 1 |', report)
            self.assertIn('## Без категории', report)
            self.assertNotIn('SRU6', report)
            settings = CategorySettings.model_validate_json(FUTURES_CATEGORIES.read_bytes())
            refreshed = catalog | {'assets': group_futures(futures[1:], shares, settings)}
            save_catalog(output, refreshed)
            self.assertNotIn('SRZ6', (output / 'catalog.json').read_text(encoding='utf-8'))
            self.assertNotIn('SRZ6', (output / 'groups.md').read_text(encoding='utf-8'))
            self.assertEqual(sorted(path.name for path in output.iterdir()), ['catalog.json', 'groups.md'])
        with self.assertRaisesRegex(ValueError, 'invalid_future_identity'):
            group_futures(futures + futures[:1], shares, settings)

    def test_active_keeps_contracts_when_one_price_batch_fails(self) -> None:
        today = utc_now()
        contracts = [
            {'uid': str(index), 'ticker': f'F{index:03d}', 'api_trade_available': True,
             'last_trade': (today + timedelta(days=1)).isoformat()}
            for index in range(101)
        ]
        catalog = {'assets': [{'name': 'Asset', 'contracts': contracts}]}

        def respond(request: httpx.Request) -> httpx.Response:
            ids = json.loads(request.content)['instrumentId']
            if request.url.path.endswith('/GetTradingStatuses'):
                self.assertLessEqual(len(ids), 100)
                return httpx.Response(200, json={'tradingStatuses': [
                    {'instrumentUid': uid, 'apiTradeAvailableFlag': uid != '2', 'limitOrderAvailableFlag': uid != '3'}
                    for uid in ids
                ]})
            self.assertTrue(request.url.path.endswith('/GetLastPrices'))
            self.assertFalse({'2', '3'}.intersection(ids))
            if '100' in ids:
                self.assertEqual(ids, ['100'])
                return httpx.Response(503)
            return httpx.Response(200, json={'lastPrices': [
                {'instrumentUid': '0', 'price': {'units': '123', 'nano': 456789123}, 'time': today.isoformat()},
            ]})

        with httpx.Client(transport=httpx.MockTransport(respond)) as client:
            items = FuturesCatalogClient(client).active(catalog)
        self.assertEqual([row['uid'] for row in items], ['0', '1', *map(str, range(4, 101))])
        self.assertEqual(items[0]['price'], '123.456789123')
        self.assertEqual(items[0]['quote_at'], today.isoformat())
        self.assertNotIn('price', items[1])
        self.assertNotIn('price', items[-1])
