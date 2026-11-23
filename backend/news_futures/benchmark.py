from argparse import Namespace
from datetime import datetime, timedelta, timezone
from functools import partial
import json
from pathlib import Path
from typing import Any

from news_futures.agents.events import match_route
from news_futures.agents.routing import DecisionsSettings, route_publication
from news_futures.common.artifacts import write_json
from news_futures.common.paths import PACKAGE
from news_futures.dataflows.publications import Publication, publication_digest
from news_futures.llm_clients.chat import chat_model
from news_futures.llm_clients.decisions import choices
from news_futures.storage.events import EventArchive


def compare(current: dict[str, Any], previous: dict[str, Any]) -> dict[str, Any]:
    if current['suite'] != previous['suite'] or current['results'].keys() != previous['results'].keys():
        raise ValueError('Наборы контрольных новостей различаются')
    changes: dict[str, list[dict[str, str]]] = {'improvements': [], 'regressions': []}
    for case, row in current['results'].items():
        for field, correct in row['checks'].items():
            if correct != previous['results'][case]['checks'][field]:
                changes['improvements' if correct else 'regressions'].append({'case': case, 'check': field})
    return changes


def run(args: Namespace) -> int:
    suite = json.loads((PACKAGE / 'defaults/news-benchmark.json').read_bytes())
    routing = DecisionsSettings.model_validate_json(args.config.read_bytes())
    directory: Path = args.directory
    directory.mkdir(parents=True, exist_ok=False)
    catalog = directory / 'catalog.json'
    write_json(catalog, {'operations': {'catalog': {'availability': 'available', 'data': suite['catalog']}}})
    tickers = {row['company_id']: row['ticker'] for row in suite['catalog']}
    report: dict[str, Any] = {'suite': publication_digest(suite), 'routing': routing.model_dump(mode='json'),
                              'event_config': json.loads(args.event_config.read_bytes()), 'results': {}}
    event_ids: dict[str, str] = {}
    with EventArchive(directory / 'events') as events:
        if events.history():
            raise ValueError('Для контрольного прогона нужен новый архив событий')
        for index, case in enumerate(suite['cases']):
            key = case['id']
            at = datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(minutes=index)
            folder = directory / key
            folder.mkdir()
            publication = Publication('benchmark', key, f'https://example.invalid/{key}', case['text'], at, at)
            write_json(folder / 'publication.json', publication.record())
            trace = route_publication(routing, folder / 'publication.json', catalog, folder / 'route',
                                      decisions=partial(choices, transport=routing.transport, aggregator=routing.aggregator))
            event = match_route(events, folder / 'route', args.event_config, model_factory=chat_model) if trace['status'] == 'completed' else None
            companies = sorted(tickers[link['company_id']] for link in trace['links']) if event else None
            if event:
                event_ids[key] = event['event_id']
            same_event = not case['related'] or (event is not None and event['event_id'] == event_ids.get(case['related']))
            novelty = event['kind'] if event else None
            report['results'][key] = {
                'companies': companies, 'novelty': novelty, 'expected_companies': case['companies'],
                'expected_novelty': case['novelty'], 'reference_fact': case['fact'],
                'assessment': event['assessment'] if event else None,
                'error': trace['error'] or ((event.get('call') or {}).get('error') if event else None),
                'checks': {'companies': companies == sorted(case['companies']),
                           'novelty': novelty == case['novelty'] and same_event},
            }
    report['correct'] = {field: sum(row['checks'][field] for row in report['results'].values())
                         for field in ('companies', 'novelty')}
    if args.baseline:
        report.update(compare(report, json.loads(args.baseline.read_bytes())))
    write_json(directory / 'report.json', report)
    print(json.dumps({k: v for k, v in report.items() if k != 'results'}, ensure_ascii=False, indent=2))
    return 0
