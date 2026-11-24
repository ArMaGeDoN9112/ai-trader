import asyncio
from collections.abc import AsyncIterator
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import httpx

from news_futures.brokers.company_descriptions import refresh_company_descriptions
from news_futures.brokers.tbank import SANDBOX_REST, restrict_to_reads
from news_futures.llm_clients.decisions import choices
from news_futures.agents.routing import DecisionsSettings, PublicationRouter
from tests.support.routing import answer


class JevTests(unittest.TestCase):
    def test_keepalive_body_cannot_extend_the_routing_timeout(self) -> None:
        class Keepalive(httpx.AsyncByteStream):
            async def __aiter__(self) -> AsyncIterator[bytes]:
                for _ in range(20):
                    await asyncio.sleep(0.02)
                    yield b' '
                raise AssertionError('response was not cancelled')

        network = httpx.MockTransport(lambda _: httpx.Response(200, stream=Keepalive()))
        with choices(network, 'test-key', transport='chat') as choose:
            result = choose('test/router:free', {}, {}, {}, timeout=0.08)
        self.assertEqual(result.error, 'openrouter_timeout')

    def test_chat_rejects_invalid_choices_without_using_decisions(self) -> None:
        questions = {'topic': {'criteria': {'related': 'A link', 'unrelated': 'No link'}}}
        valid = {'type': 'choice', 'choice': 'related', 'confidence': 1.0,
                 'probabilities': {'related': 1.0, 'unrelated': 0.0}}
        for finish, responses in (
            ('length', {'topic': valid}),
            ('stop', {'other': valid}),
            ('stop', {'topic': valid | {'probabilities': {'related': 0.1, 'unrelated': 0.9}}}),
        ):
            with self.subTest(finish=finish, responses=responses):
                def reply(request: httpx.Request) -> httpx.Response:
                    self.assertEqual(request.url.path, '/api/v1/chat/completions')
                    return httpx.Response(200, json={
                        'id': 'answer', 'model': 'test/router:free', 'provider': 'Test',
                        'choices': [{'finish_reason': finish, 'message': {'content': json.dumps(responses)}}],
                    })
                with choices(httpx.MockTransport(reply), 'test-key', transport='chat') as choose:
                    result = choose('test/router:free', questions, {}, {'topic': 'topic'}, timeout=2)
                self.assertEqual(result.error, 'invalid_decision')
                self.assertEqual(result.answers, {})

    def test_category_limits_company_requests_and_keeps_mentions_and_the_position(self) -> None:
        with TemporaryDirectory() as temp:
            root = Path(temp)
            publication, catalog, config = self.inputs(root, 4)
            post = json.loads(publication.read_bytes())
            publication.write_text(json.dumps(post | {'text': 'Проверка связи с T2.'}), encoding='utf-8')
            report = json.loads(catalog.read_bytes())
            for row in report['operations']['catalog']['data']:
                row['share_id'] = row['company_id']
            catalog.write_text(json.dumps(report), encoding='utf-8')
            description = 'Производит оборудование для солнечной энергетики.'

            def asset_details(request: httpx.Request) -> httpx.Response:
                self.assertEqual(str(request.url), f'{SANDBOX_REST}InstrumentsService/GetAssetBy')
                self.assertEqual(json.loads(request.content), {'id': 'asset-2'})
                return httpx.Response(200, json={'asset': {'uid': 'asset-2', 'description': f'  {description}\n'}})

            with httpx.Client(transport=httpx.MockTransport(asset_details),
                              event_hooks={'request': [restrict_to_reads]}) as broker:
                self.assertEqual(refresh_company_descriptions(broker, catalog, {'T2'}), {'assets': 1, 'described': 1})
            futures = root / 'futures.json'
            futures.write_text(json.dumps({
                'categories': {'oil': 'Oil', 'finance': 'Finance'},
                'assets': [{'categories': ['oil' if index == 0 else 'finance'],
                            'underlying_position_uid': f'asset-{index}'} for index in range(4)],
            }), encoding='utf-8')
            requests: list[dict[str, object]] = []

            def respond(request: httpx.Request) -> httpx.Response:
                body = json.loads(request.content)
                requests.append(body)
                if len(requests) == 1:
                    self.assertEqual(list(body['questions']), ['category_oil', 'category_finance'])
                    answers = {key: {'type': 'choice', 'choice': choice, 'confidence': 1.0,
                                     'probabilities': {'related': float(choice == 'related'),
                                                       'unrelated': float(choice == 'unrelated')}}
                               for key, choice in [('category_oil', 'related'), ('category_finance', 'unrelated')]}
                else:
                    self.assertEqual([body['state'][key]['tickers'][0] for key in body['questions']],
                                     ['T0', 'T2', 'T3'])
                    self.assertEqual(body['state']['company_1']['description'], description)
                    self.assertNotIn('description', body['state']['company_0'])
                    answers = {key: answer('none') for key in body['questions']}
                return httpx.Response(200, json={'model': body['model'], 'id': 'decision', 'answers': answers,
                                                  'usage': {'input_tokens': 25, 'output_tokens': 5}})

            router = PublicationRouter(DecisionsSettings.model_validate_json(config.read_bytes()),
                                       lambda: choices(httpx.MockTransport(respond), 'secret'))
            trace = router.route(publication, catalog, root / 'run',
                futures_catalog=futures, position_company='asset-3')
            self.assertEqual(len(requests), 2)
            self.assertEqual(trace['candidate_count'], 3)
            self.assertEqual(trace['links'], [])
            snapshot = json.loads((root / 'run' / 'catalog.json').read_bytes())
            self.assertEqual(snapshot['asset-2']['description'], description)
            category = json.loads((root / 'run' / 'category.json').read_bytes())
            self.assertEqual(category['selected'], ['oil'])
            self.assertEqual(category['candidates'], ['asset-0', 'asset-2', 'asset-3'])
            self.assertEqual(category['usage'], {'input_tokens': 25, 'output_tokens': 5, 'cost': None})

            router = PublicationRouter(DecisionsSettings.model_validate_json(config.read_bytes()),
                                       lambda: choices(httpx.MockTransport(lambda _: httpx.Response(502)), 'secret'))
            failed = router.route(publication, catalog, root / 'failed',
                futures_catalog=futures)
            self.assertEqual(failed['error'], 'http_502')
            self.assertEqual(failed['batches'], [])
            self.assertEqual(json.loads((root / 'failed' / 'category.json').read_bytes())['status'], 'failed')

    def test_full_catalog_uses_one_question_per_company_and_freezes_the_model(self) -> None:
        with TemporaryDirectory() as temp:
            root = Path(temp)
            publication, catalog, config = self.inputs(root, 5)
            config.write_text('{"model":"typesafe/jev-1.14","batch_size":2,"timeout_ms":1200}', encoding='utf-8')
            requested_models: list[str] = []
            requested_tickers: list[str] = []

            def respond(request: httpx.Request) -> httpx.Response:
                body = json.loads(request.content)
                model = body['model']
                requested_models.append(model)
                for key in body['questions']:
                    requested_tickers.extend(body['state'][key]['tickers'])
                self.assertEqual(request.extensions['timeout']['read'], 1.2)
                config.write_text('{"model":"typesafe/jev-1.13","batch_size":2,"timeout_ms":1200}', encoding='utf-8')
                return httpx.Response(200, json={
                    'model': model, 'id': 'gen-dec-1',
                    'answers': {
                        key: answer('direct' if body['state'][key]['tickers'] == ['T4'] else 'none')
                        for key in body['questions']
                    },
                })

            network = httpx.MockTransport(respond)
            router = PublicationRouter(DecisionsSettings.model_validate_json(config.read_bytes()),
                                       lambda: choices(network, 'secret'))
            first = router.route(publication, catalog, root / 'first')
            self.assertEqual(requested_models, ['typesafe/jev-1.14'] * 3)
            self.assertEqual(requested_tickers, [f'T{i}' for i in range(5)])
            self.assertEqual([(link['company_id'], link['kind']) for link in first['links']],
                             [('asset-4', 'direct')])
            router = PublicationRouter(DecisionsSettings.model_validate_json(config.read_bytes()),
                                       lambda: choices(network, 'secret'))
            second = router.route(publication, catalog, root / 'second')
            self.assertEqual(requested_models[3:], ['typesafe/jev-1.13'] * 3)
            self.assertNotEqual(first['settings_version'], second['settings_version'])

    def test_empty_result_is_distinct_from_unknown_keys_malformed_answers_and_service_failure(self) -> None:
        with TemporaryDirectory() as temp:
            root = Path(temp)
            publication, catalog, config = self.inputs(root, 1)
            cases = [
                ('empty', {'company_0': answer('none')}, None),
                ('uncertain', {'company_0': {
                    'type': 'choice', 'choice': 'none', 'confidence': 0.1,
                    'probabilities': {'none': 0.3, 'direct': 0.29, 'industry': 0.22,
                                      'uncertain': 0.19, 'commodity': 0, 'regulation': 0},
                }}, None),
                ('unknown', {'unknown-asset': answer('direct')}, 'invalid_decision'),
                ('malformed', {'company_0': answer('direct', 0.1)}, 'invalid_decision'),
                ('malformed-envelope', None, 'invalid_decision'),
                ('missing-request-id', {'company_0': answer('none')}, 'invalid_decision'),
                ('unavailable', None, 'service_unavailable'),
            ]
            for name, answers, expected_error in cases:
                with self.subTest(name=name):
                    def respond(request: httpx.Request) -> httpx.Response:
                        if name == 'unavailable':
                            raise httpx.ConnectError('fake secret', request=request)
                        return httpx.Response(200, json={
                            'model': 'typesafe/jev-1.14',
                            'id': None if name == 'missing-request-id' else 'fake secret',
                            'usage': {'cost': 0.01, 'input_tokens': 'invalid'}, 'answers': answers,
                        })

                    router = PublicationRouter(DecisionsSettings.model_validate_json(config.read_bytes()),
                                               lambda: choices(httpx.MockTransport(respond), 'fake secret'))
                    result = router.route(publication, catalog, root / name)
                    self.assertEqual(result['error'], expected_error)
                    self.assertEqual(result['status'], 'failed' if expected_error else 'completed')
                    if name == 'uncertain':
                        self.assertEqual([link['kind'] for link in result['links']], ['uncertain'])
                    else:
                        self.assertEqual(result['links'], None if expected_error else [])
                    self.assertNotIn('fake secret', (root / name / 'batch-001.json').read_text(encoding='utf-8'))
                    if name != 'unavailable':
                        self.assertEqual(result['cost_usd'], 0.01)

    def test_groq_limits_the_number_of_companies_per_request(self) -> None:
        with TemporaryDirectory() as temp:
            root = Path(temp)
            publication, catalog, config = self.inputs(root, 21)
            model = 'openai/gpt-oss-120b'
            config.write_text(json.dumps({'model': model, 'transport': 'chat', 'aggregator': 'groq'}), encoding='utf-8')

            def respond(request: httpx.Request) -> httpx.Response:
                body = json.loads(request.content)
                questions = json.loads(body['messages'][1]['content'])['questions']
                return httpx.Response(200, json={'model': model, 'id': 'test', 'choices': [
                    {'finish_reason': 'stop', 'message': {'content': json.dumps({key: answer('none') for key in questions})}},
                ]})

            network = httpx.MockTransport(respond)
            router = PublicationRouter(DecisionsSettings.model_validate_json(config.read_bytes()),
                                       lambda: choices(network, 'test-key', transport='chat', aggregator='groq'))
            trace = router.route(publication, catalog, root / 'run')
            self.assertEqual(trace['status'], 'completed')
            self.assertEqual([len(batch['company_ids']) for batch in trace['batches']], [10, 10, 1])

    def test_later_batch_failure_keeps_the_audit_but_withholds_all_links(self) -> None:
        with TemporaryDirectory() as temp:
            root = Path(temp)
            publication, catalog, config = self.inputs(root, 41)
            requests = 0

            def respond(request: httpx.Request) -> httpx.Response:
                nonlocal requests
                requests += 1
                return httpx.Response(200, json={
                    'model': 'typesafe/jev-1.14' if requests == 1 else 'typesafe/jev-1.13',
                    'id': f'gen-dec-{requests}', 'usage': {'cost': 0.01},
                    'answers': {key: answer('direct') for key in json.loads(request.content)['questions']},
                })

            router = PublicationRouter(DecisionsSettings.model_validate_json(config.read_bytes()),
                                       lambda: choices(httpx.MockTransport(respond), 'secret'))
            trace = router.route(publication, catalog, root / 'run')
            self.assertEqual(trace['status'], 'failed')
            self.assertIsNone(trace['links'])
            self.assertEqual(trace['cost_usd'], 0.02)
            self.assertEqual(len(trace['batches']), 2)
            self.assertTrue((root / 'run/batch-001.json').is_file())

    def inputs(self, root: Path, size: int) -> tuple[Path, Path, Path]:
        publication = root / 'publication.json'
        publication.write_text(json.dumps({
            'id': 'sample:1', 'url': 'https://example.invalid/1',
            'text': 'Публикация для проверки каталога.',
        }), encoding='utf-8')
        catalog = root / 'diagnostics.json'
        rows = [{'company_id': f'asset-{i}', 'company_name': f'Компания {i}', 'ticker': f'T{i}'}
                for i in range(size)]
        catalog.write_text(json.dumps({'operations': {'catalog': {
            'availability': 'available', 'data': [*rows, rows[0]],
        }}}), encoding='utf-8')
        config = root / 'config.json'
        config.write_text('{"model":"typesafe/jev-1.14"}', encoding='utf-8')
        return publication, catalog, config

    def test_independent_company_links_are_saved_for_the_analyst(self) -> None:
        with TemporaryDirectory() as temp:
            root = Path(temp)
            publication = root / 'publication.json'
            publication.write_text(json.dumps({
                'id': 'sample:1', 'url': 'https://example.invalid/1',
                'text': 'Минфин предложил новый сбор для российских нефтедобытчиков.',
            }), encoding='utf-8')
            catalog = root / 'diagnostics.json'
            catalog.write_text(json.dumps({'source': 'control', 'operations': {'catalog': {
                'availability': 'available', 'data': [
                    {'company_id': ticker, 'company_name': name, 'ticker': ticker}
                    for ticker, name in [('LKOH', 'Лукойл'), ('ROSN', 'Роснефть'), ('SBER', 'Сбербанк')]
                ],
            }}}), encoding='utf-8')
            config = root / 'config.json'
            config.write_text('{"model":"typesafe/jev-1.14"}', encoding='utf-8')

            def respond(request: httpx.Request) -> httpx.Response:
                self.assertEqual(str(request.url), 'https://openrouter.ai/api/alpha/decisions')
                self.assertEqual(request.headers['Authorization'], 'Bearer test-key')
                body = json.loads(request.content)
                self.assertEqual(body['model'], 'typesafe/jev-1.14')
                self.assertEqual(len(body['questions']), 3)
                self.assertNotIn('test-key', request.content.decode())
                return httpx.Response(200, json={
                    'model': 'typesafe/jev-1.14-20261014', 'id': 'gen-dec-1', 'provider': 'TypeSafe',
                    'usage': {'cost': 0.0001},
                    'answers': dict(zip(body['questions'], [
                        answer('regulation'), answer('direct', 0.55), answer('none'),
                    ], strict=True)),
                })

            router = PublicationRouter(DecisionsSettings.model_validate_json(config.read_bytes()),
                                       lambda: choices(httpx.MockTransport(respond), 'test-key'))
            trace = router.route(publication, catalog, root / 'run')
            self.assertEqual(trace['status'], 'completed')
            links = trace['links']
            self.assertEqual([(link['company_id'], link['kind']) for link in links],
                             [('LKOH', 'inferred'), ('ROSN', 'uncertain')])
            self.assertEqual(links[0]['basis'], 'regulation')
            self.assertTrue(links[0]['requires_analyst_review'])
            self.assertEqual(links[0]['publication_id'], 'sample:1')
            self.assertEqual(links[0]['publication_url'], 'https://example.invalid/1')
            self.assertEqual(trace['actual_model'], 'typesafe/jev-1.14-20261014')
            self.assertEqual(trace['cost_usd'], 0.0001)
            self.assertEqual(json.loads((root / 'run/trace.json').read_text(encoding='utf-8')), trace)
