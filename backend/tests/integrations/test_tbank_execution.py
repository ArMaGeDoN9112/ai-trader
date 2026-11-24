from collections.abc import Iterator
from contextlib import closing
from dataclasses import dataclass, field
from datetime import timedelta
from decimal import Decimal
from itertools import count
import json
from typing import Any
from unittest.mock import patch
from uuid import UUID

import httpx
from tests.support.risk import RiskFixture

from news_futures.storage.events import EventArchive
from news_futures.storage.publications import Archive
from news_futures.trading.executor import SandboxExecutor
from news_futures.storage.trades import trade_journal
from news_futures.brokers.tbank import TBankSandbox, quotation, restrict_to_reads
from news_futures.brokers.mcp_orders import CANCEL, CANCEL_STOP, CREATE, FIELDS, STOP, TBankMCPSandbox


@dataclass
class SimulatedTBank:
    case: RiskFixture
    mcp: bool = False
    entry_fill: int = 1
    resting_entry: bool = False
    entry_request_id: bool = True
    lost_rest_entry: bool = False
    lost_mcp_entry: bool = False
    close_fill: int | None = None
    reject_take_profit: bool = False
    limit_stop_loss: bool = False
    execute_on_cancel: tuple[str, ...] = ()
    cancellable_order: str = 'entry'
    positions: int = field(default=0, init=False)
    writes: list[tuple[str, dict[str, Any]]] = field(default_factory=list, init=False)
    mcp_writes: list[str] = field(default_factory=list, init=False)
    orders: dict[str, dict[str, Any]] = field(default_factory=dict, init=False)
    stops: dict[str, dict[str, Any]] = field(default_factory=dict, init=False)
    next_key: Iterator[int] = field(default_factory=lambda: count(1), init=False)
    events: EventArchive = field(init=False)

    def start(self) -> tuple[SandboxExecutor, dict[str, str]]:
        approval = self.case.approved()
        archive = Archive(self.case.publications_db)
        self.case.enterContext(closing(archive.db))
        self.events = self.case.enterContext(EventArchive(self.case.events_db))
        broker: TBankSandbox | TBankMCPSandbox
        client = self.case.enterContext(httpx.Client(
            transport=httpx.MockTransport(self.reply), event_hooks={'request': [restrict_to_reads]} if self.mcp else None,
        ))
        account_id, contract_id = self.case.account_id, self.case.contract_id
        if self.mcp:
            async_client = httpx.AsyncClient
            self.case.enterContext(patch('news_futures.brokers.mcp_orders.httpx.AsyncClient',
                                         side_effect=lambda **kw: async_client(transport=httpx.MockTransport(self.mcp_reply), **kw)))
            self.case.enterContext(patch('news_futures.brokers.mcp_orders.load_token', return_value='test-token'))
            broker = TBankMCPSandbox(client, account_id, contract_id, 'sber', None)
            broker.prepare()
            self.case.assertEqual(self.mcp_writes, [])
        else:
            broker = TBankSandbox(client, account_id, contract_id, 'sber')
        executor = SandboxExecutor(self.events, broker)
        return executor, executor.start(archive, approval, allowed_contracts={contract_id}, allow_independent_stops=True)

    def cycle(self) -> dict[str, Any]:
        cycle, = trade_journal(self.events.db)
        return cycle

    def methods(self) -> list[str]:
        return [method for method, _ in self.writes]

    def stop_requests(self) -> list[dict[str, Any]]:
        return [args for method, args in self.writes if method == 'PostSandboxStopOrder']

    def complete_pending_close(self) -> None:
        order = next(row for row in self.orders.values() if row['orderId'].startswith('exit-'))
        order.update(executionReportStatus='EXECUTION_REPORT_STATUS_FILL', lotsExecuted='1')
        self.positions = 0

    def reply(self, request: httpx.Request) -> httpx.Response:
        one = {'units': '1', 'nano': 0}
        price = {'units': '300', 'nano': 0}
        cash = {'units': '100000', 'nano': 0, 'currency': 'rub'}
        margin = {'units': '1000', 'nano': 0, 'currency': 'rub'}
        self.case.assertEqual(request.url.host, 'sandbox-invest-public-api.tbank.ru')
        method = request.url.path.rsplit('/', 1)[1]
        args = json.loads(request.content)
        if method.startswith(('Post', 'Cancel')):
            self.writes.append((method, args))
        if method.startswith('Post') or args.get('orderIdType') == 'ORDER_ID_TYPE_REQUEST':
            self.case.assertEqual(args['orderId'], str(UUID(args['orderId'])))
        if method == 'PostSandboxOrder':
            entering = args['orderType'] == 'ORDER_TYPE_LIMIT'
            if entering:
                self.case.assertEqual(self.positions, 0)
            else:
                self.case.assertEqual(int(args['quantity']), self.positions)
                self.case.assertTrue(all(stop['status'] in ('STOP_ORDER_STATUS_CANCELED', 'STOP_ORDER_STATUS_EXECUTED')
                                         for stop in self.stops.values()))
            filled = self.entry_fill if entering else self.positions
            if not entering and self.close_fill is not None:
                filled = self.close_fill
            self.positions = filled if entering else self.positions - filled
            order_id = 'entry' if entering else f'exit-{len(self.orders)}'
            self.orders[args['orderId']] = {
                'orderId': order_id, 'orderRequestId': args['orderId'], 'direction': args['direction'],
                'instrumentUid': self.case.contract_id, 'lotsExecuted': str(filled), 'lotsRequested': args['quantity'],
                'executionReportStatus': ('EXECUTION_REPORT_STATUS_CANCELLED' if filled < int(args['quantity'])
                                          else 'EXECUTION_REPORT_STATUS_FILL'),
                'averagePositionPrice': price,
            }
            if entering and self.resting_entry:
                self.orders[args['orderId']]['executionReportStatus'] = 'EXECUTION_REPORT_STATUS_PARTIALLYFILL'
            if entering and not self.entry_request_id:
                del self.orders[args['orderId']]['orderRequestId']
            if entering and self.lost_rest_entry:
                raise httpx.ReadTimeout('entry accepted', request=request)
            if not entering and self.close_fill == 0:
                self.orders[args['orderId']]['executionReportStatus'] = 'EXECUTION_REPORT_STATUS_NEW'
            return httpx.Response(200, json={'orderId': order_id})
        if method == 'PostSandboxStopOrder':
            self.case.assertEqual(int(args['quantity']), self.positions)
            stop_id = args['stopOrderType']
            if self.reject_take_profit and stop_id == 'STOP_ORDER_TYPE_TAKE_PROFIT':
                return httpx.Response(400, json={'code': 3, 'description': '30035'})
            self.stops[stop_id] = {
                'stopOrderId': stop_id, 'orderType': args['stopOrderType'], 'direction': args['direction'],
                'instrumentUid': self.case.contract_id, 'stopPrice': args['stopPrice'],
                'lotsRequested': args['quantity'], 'status': 'STOP_ORDER_STATUS_ACTIVE',
                'exchangeOrderType': args['exchangeOrderType'], 'takeProfitType': args.get('takeProfitType'),
            }
            if self.limit_stop_loss and stop_id == 'STOP_ORDER_TYPE_STOP_LOSS':
                self.stops[stop_id]['exchangeOrderType'] = 'EXCHANGE_ORDER_TYPE_LIMIT'
            return httpx.Response(200, json={'stopOrderId': stop_id})
        if method == 'CancelSandboxStopOrder':
            stop = self.stops[args['stopOrderId']]
            if stop['orderType'] in self.execute_on_cancel:
                child_id = 'child-' + args['stopOrderId']
                stop.update(status='STOP_ORDER_STATUS_EXECUTED', exchangeOrderId=child_id)
                self.positions -= 1
                self.orders[child_id] = {
                    'orderId': child_id, 'direction': 'ORDER_DIRECTION_SELL', 'instrumentUid': self.case.contract_id,
                    'lotsExecuted': '1', 'lotsRequested': stop['lotsRequested'], 'averagePositionPrice': price,
                    'executionReportStatus': ('EXECUTION_REPORT_STATUS_PARTIALLYFILL' if int(stop['lotsRequested']) > 1
                                              else 'EXECUTION_REPORT_STATUS_FILL'),
                }
                return httpx.Response(400, json={'code': 3})
            stop['status'] = 'STOP_ORDER_STATUS_CANCELED'
            return httpx.Response(200, json={})
        if method == 'GetSandboxOrderState':
            expected = 'EXCHANGE' if self.mcp or args['orderId'].startswith('child-') else 'REQUEST'
            self.case.assertEqual(args['orderIdType'], 'ORDER_ID_TYPE_' + expected)
            if self.mcp:
                return httpx.Response(200, json=next(
                    row for row in self.orders.values() if row['orderId'] == args['orderId']
                ))
            return httpx.Response(200, json=self.orders[args['orderId']])
        if method == 'CancelSandboxOrder':
            self.case.assertEqual(args['orderIdType'], 'ORDER_ID_TYPE_EXCHANGE')
            expected_id = self.cancellable_order
            self.case.assertEqual(args['orderId'], expected_id)
            order = next(row for row in self.orders.values() if row['orderId'] == expected_id)
            order['executionReportStatus'] = 'EXECUTION_REPORT_STATUS_CANCELLED'
            return httpx.Response(200, json={})
        data = {
            'GetSandboxAccounts': {'accounts': [{'id': self.case.account_id, 'status': 'ACCOUNT_STATUS_OPEN'}]},
            'FutureBy': {'instrument': {
                'ticker': 'SRZ6', 'classCode': 'SPBFUT',
                'uid': self.case.contract_id, 'lot': 1, 'currency': 'rub', 'assetType': 'TYPE_SECURITY',
                'basicAssetPositionUid': 'sber-share', 'lastTradeDate': (self.case.now + timedelta(days=1)).isoformat(),
                'minPriceIncrement': one, 'minPriceIncrementAmount': one,
                'initialMarginOnBuy': margin, 'initialMarginOnSell': margin,
                'buyAvailableFlag': True, 'sellAvailableFlag': True,
            }},
            'GetLastPrices': {'lastPrices': [
                {'instrumentUid': self.case.contract_id, 'price': price, 'time': self.case.now.isoformat()},
            ]},
            'GetTradingStatus': {'instrumentUid': self.case.contract_id, 'apiTradeAvailableFlag': True,
                                 'tradingStatus': 'SECURITY_TRADING_STATUS_NORMAL_TRADING',
                                 'limitOrderAvailableFlag': True, 'marketOrderAvailableFlag': True},
            'GetSandboxPositions': {
                'accountId': self.case.account_id, 'limitsLoadingInProgress': False,
                'securities': [], 'options': [], 'futures': [
                    {'instrumentUid': self.case.contract_id, 'balance': str(self.positions), 'blocked': '0'},
                ] if self.positions else [],
            },
            'GetSandboxPortfolio': {'accountId': self.case.account_id, 'totalAmountPortfolio': cash},
            'GetSandboxWithdrawLimits': {'money': [cash]},
            'GetSandboxOrders': {'orders': [order for order in self.orders.values()
                                           if order['executionReportStatus'] in ('EXECUTION_REPORT_STATUS_NEW',
                                                                                'EXECUTION_REPORT_STATUS_PARTIALLYFILL')]},
            'GetSandboxStopOrders': {'stopOrders': list(self.stops.values())},
        }
        return httpx.Response(200, json=data[method])

    def mcp_reply(self, request: httpx.Request) -> httpx.Response:
        self.case.assertEqual(str(request.url), 'https://sandbox-invest-public-api.tbank.ru/mcp')
        message = json.loads(request.content)
        if 'id' not in message:
            return httpx.Response(202)
        if message['method'] == 'initialize':
            result: Any = {'protocolVersion': message['params']['protocolVersion'],
                           'capabilities': {'tools': {}}, 'serverInfo': {'name': 'control', 'version': '1'}}
        elif message['method'] == 'tools/list':
            result = {'tools': [{'name': name, 'inputSchema': {
                'type': 'object', 'properties': dict.fromkeys(fields, {}),
            }, 'outputSchema': {'type': 'object', 'properties': {key: {'type': 'string'}}}}
                for name, (fields, key) in FIELDS.items()]}
        else:
            self.case.assertEqual(message['method'], 'tools/call')
            name, args = (message['params'][key] for key in ('name', 'arguments'))
            self.mcp_writes.append(name)
            self.case.assertNotIn('orderId', args if name == CREATE else {})
            if name in (CREATE, STOP):
                self.case.assertEqual(args['instrumentId'], 'SRZ6_SPBFUT')
                self.case.assertEqual(args['priceType'], 'PRICE_TYPE_POINT')
                self.case.assertIs(type(args['quantity']), int)
                args.update(instrumentId=self.case.contract_id, quantity=str(args['quantity']),
                            orderId=str(UUID(int=next(self.next_key))))
                for field in ('price', 'stopPrice'):
                    if field in args:
                        args[field] = quotation(Decimal(args[field]['value']))
                if name == CREATE and args['orderType'] == 'ORDER_TYPE_LIMIT':
                    self.case.assertEqual(args['timeInForce'], 'TIME_IN_FORCE_FILL_AND_KILL')
            method = {CREATE: 'PostSandboxOrder', STOP: 'PostSandboxStopOrder',
                      CANCEL: 'CancelSandboxOrder', CANCEL_STOP: 'CancelSandboxStopOrder'}[name]
            if name == CANCEL:
                args['orderIdType'] = 'ORDER_ID_TYPE_EXCHANGE'
            response = self.reply(httpx.Request('POST', f'https://sandbox-invest-public-api.tbank.ru/{method}', json=args))
            if self.lost_mcp_entry:
                return httpx.Response(502)
            result = {'content': [], 'structuredContent': response.json() or {'time': self.case.now.isoformat()}}
        return httpx.Response(200, json={'jsonrpc': '2.0', 'id': message['id'], 'result': result})

class TBankExecutionTest(RiskFixture):
    def test_separate_native_requests_protect_actual_fill_and_close(self) -> None:
        broker = SimulatedTBank(self)
        executor, result = broker.start()
        self.assert_closed(broker, self.close_protected(executor, result))

    def test_explicit_tp_rejection_cancels_sl_before_emergency_close(self) -> None:
        broker = SimulatedTBank(self, reject_take_profit=True)
        _, result = broker.start()
        self.assert_closed(broker, result)

    def test_limit_stop_loss_does_not_confirm_market_protection(self) -> None:
        broker = SimulatedTBank(self, limit_stop_loss=True)
        _, result = broker.start()
        self.assertEqual(result['status'], 'closed', result)
        self.assertEqual(broker.methods(), [
            'PostSandboxOrder', 'PostSandboxStopOrder', 'CancelSandboxStopOrder', 'PostSandboxOrder',
        ])
        self.assertEqual(broker.positions, 0)

    def test_partial_close_is_reconciled_before_submitting_only_the_residual(self) -> None:
        broker = SimulatedTBank(self, entry_fill=3, close_fill=1)
        executor, result = broker.start()
        self.assertEqual(self.close_protected(executor, result)['reason'], 'close_residual_pending')
        self.assertEqual(broker.positions, 2)
        self.assertEqual(executor.reconcile()['reason'], 'close_residual_pending')
        self.assert_closed(broker, executor.reconcile(), protected_lots='3')

    def test_lost_entry_response_is_reconciled_by_request_key_without_resubmission(self) -> None:
        broker = SimulatedTBank(self, lost_rest_entry=True)
        executor, result = broker.start()
        self.assert_closed(broker, self.close_protected(executor, result))

    def test_active_partial_entry_remainder_is_canceled_before_protecting(self) -> None:
        broker = SimulatedTBank(self, resting_entry=True)
        executor, result = broker.start()
        self.assert_closed(broker, self.close_protected(executor, result))
        self.assertEqual(broker.methods()[:3], ['PostSandboxOrder', 'CancelSandboxOrder', 'PostSandboxStopOrder'])

    def test_unidentified_active_order_is_not_canceled(self) -> None:
        broker = SimulatedTBank(self, resting_entry=True, entry_request_id=False, lost_rest_entry=True)
        executor, result = broker.start()
        self.assert_entry_blocked(broker, executor, result, 'unresolved_broker_state')

    def test_pending_market_close_is_allowed_to_finish(self) -> None:
        broker = SimulatedTBank(self, close_fill=0)
        executor, result = broker.start()
        self.assertEqual(self.close_protected(executor, result)['reason'], 'unresolved_broker_state')
        self.assertEqual(executor.reconcile()['reason'], 'unresolved_broker_state')
        broker.complete_pending_close()
        self.assert_closed(broker, executor.reconcile())
        self.assertNotIn('CancelSandboxOrder', broker.methods())

    def test_stop_activating_during_close_is_reconciled_before_closing_residual(self) -> None:
        broker = SimulatedTBank(self, entry_fill=3, execute_on_cancel=('STOP_ORDER_TYPE_STOP_LOSS',),
                                cancellable_order='child-STOP_ORDER_TYPE_STOP_LOSS')
        executor, result = broker.start()
        self.assert_closed(broker, self.close_protected(executor, result), protected_lots='3')
        self.assertEqual(broker.methods()[-4:], [
            'CancelSandboxStopOrder', 'CancelSandboxStopOrder', 'CancelSandboxOrder', 'PostSandboxOrder',
        ])
        self.assertEqual(broker.writes[-1][1]['quantity'], '2')

    def test_two_activated_stops_block_on_reverse_position_without_sending_another_exit(self) -> None:
        broker = SimulatedTBank(self, execute_on_cancel=('STOP_ORDER_TYPE_STOP_LOSS', 'STOP_ORDER_TYPE_TAKE_PROFIT'))
        executor, result = broker.start()
        self.assertEqual(self.close_protected(executor, result)['reason'], 'fills_and_position_disagree')
        self.assertEqual(broker.positions, -1)
        self.assertEqual(executor.reconcile()['status'], 'blocked')
        self.assertEqual(broker.cycle()['status'], 'blocked')
        self.assert_stop_requests(broker, '1')
        self.assertEqual(broker.methods().count('PostSandboxOrder'), 1)

    def test_mcp_submits_and_closes_with_exchange_receipts(self) -> None:
        broker = SimulatedTBank(self, mcp=True)
        executor, result = broker.start()
        self.assert_closed(broker, self.close_protected(executor, result))
        self.assertEqual(broker.cycle()['source'], 'sandbox_mcp')
        self.assertEqual(broker.mcp_writes, [CREATE, STOP, STOP, CANCEL_STOP, CANCEL_STOP, CREATE])

    def test_lost_mcp_entry_receipt_blocks_without_resubmission(self) -> None:
        broker = SimulatedTBank(self, mcp=True, lost_mcp_entry=True)
        executor, result = broker.start()
        self.assert_entry_blocked(broker, executor, result, 'mcp_order_submission_unconfirmed')
        self.assertEqual(broker.cycle()['source'], 'sandbox_mcp')
        self.assertEqual(broker.mcp_writes, [CREATE])

    def test_mcp_cancels_confirmed_entry_remainder_before_stops(self) -> None:
        broker = SimulatedTBank(self, mcp=True, resting_entry=True)
        executor, result = broker.start()
        self.assert_closed(broker, self.close_protected(executor, result))
        self.assertEqual(broker.cycle()['source'], 'sandbox_mcp')
        self.assertEqual(broker.mcp_writes, [CREATE, CANCEL, STOP, STOP, CANCEL_STOP, CANCEL_STOP, CREATE])

    def close_protected(self, executor: SandboxExecutor, result: dict[str, str]) -> dict[str, str]:
        self.assertEqual(result['status'], 'protected', result)
        self.assertEqual(executor.reconcile(close=True, contract_id='other')['reason'], 'sandbox_selection_mismatch')
        self.assertEqual(executor.reconcile(contract_id=self.contract_id)['status'], 'protected')
        return executor.reconcile(close=True)

    def assert_closed(self, broker: SimulatedTBank, result: dict[str, str], *, protected_lots: str = '1') -> None:
        self.assertEqual(result['status'], 'closed', result)
        self.assertEqual(broker.cycle()['status'], 'closed')
        self.assert_stop_requests(broker, protected_lots)

    def assert_stop_requests(self, broker: SimulatedTBank, lots: str) -> None:
        stop_requests = broker.stop_requests()
        self.assertEqual([(args['stopOrderType'], args['stopPrice']['units']) for args in stop_requests],
                         [('STOP_ORDER_TYPE_STOP_LOSS', '290'), ('STOP_ORDER_TYPE_TAKE_PROFIT', '320')])
        self.assertEqual({args['quantity'] for args in stop_requests}, {lots})
        self.assertEqual(len({args['orderId'] for args in stop_requests}), 2)
        self.assertEqual(sum(method == 'PostSandboxOrder' and args['orderType'] == 'ORDER_TYPE_LIMIT'
                             for method, args in broker.writes), 1)

    def assert_entry_blocked(self, broker: SimulatedTBank, executor: SandboxExecutor,
                             result: dict[str, str], reason: str) -> None:
        self.assertEqual(result['reason'], reason)
        self.assertEqual(executor.reconcile()['status'], 'blocked')
        self.assertEqual(broker.methods(), ['PostSandboxOrder'])
        self.assertEqual(broker.cycle()['status'], 'blocked')
        self.assertEqual(broker.stop_requests(), [])
