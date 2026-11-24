"""Read-only browser projection of publication, event and execution evidence."""

from datetime import datetime, timezone
import json
from pathlib import Path
import re
from typing import Any, Iterator, cast

from sqlalchemy import Connection

from news_futures.api.redaction import visible
from news_futures.storage.database import has_table, read_archive
from news_futures.storage.delivery import RevisionQueue
from news_futures.storage.publications import Archive
from news_futures.storage.trades import journal_events
from news_futures.common.paths import persistent_path
from news_futures.agents.analysis import TEAM_DIRECTORY, TOOLS
from news_futures.dataflows.publications import TEST_SOURCE
from news_futures.dataflows.publications import publication_digest


REVISION = re.compile(r'[0-9a-f]{64}')


def artifact(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_bytes())
    except FileNotFoundError:
        return {}
    if not isinstance(value, dict):
        raise ValueError('invalid_artifact')
    return value


def fields(record: dict[str, Any], *keys: str) -> dict[str, Any]:
    return {key: record[key] for key in keys if key in record}


def token_usage(sources: list[object]) -> dict[str, int | bool | None] | None:
    if not sources:
        return None
    usage = [source if isinstance(source, dict) else {} for source in sources]
    totals: dict[str, int | bool | None] = {}
    partial = False
    for key in ('input', 'output'):
        counts = [count for source in usage if type(count := source.get(f'{key}_tokens')) is int and count >= 0]
        totals[key] = sum(counts) if counts else None
        partial |= len(counts) < len(usage)
    known = [count for count in totals.values() if count is not None]
    return totals | {'total': sum(known) if known else None, 'partial': partial}


def response(record: dict[str, Any]) -> dict[str, Any]:
    output = fields(record, 'output', 'raw_output', 'refusal', 'requested_model', 'actual_model',
                    'aggregator', 'provider', 'error')
    raw = output.get('raw_output')
    if isinstance(raw, str):
        try:
            decoded = json.loads(raw)
        except ValueError:
            pass
        else:
            redacted = visible(decoded)
            if redacted != decoded:
                output['raw_output'] = json.dumps(redacted, ensure_ascii=False)
    return output


def edition(publication: dict[str, Any]) -> dict[str, Any]:
    return fields(publication, 'id', 'source', 'text', 'url', 'published_at', 'edited_at', 'received_at',
                  'change', 'unread_media')


def route_attempts(directory: Path) -> list[Path]:
    return sorted((path for path in directory.glob('route*') if path.is_dir()
                   and (path.name == 'route' or path.name.startswith('route-interrupted-'))),
                  key=lambda path: when(path / 'trace.json', {}) or when(path, {}))


def when(path: Path, record: dict[str, Any]) -> str:
    if at := record.get('at') or record.get('formed_at') or record.get('started_at'):
        return str(at)
    try:
        return datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).isoformat()
    except FileNotFoundError:
        return ''


def runtime_rows(db: Connection | None, revision: str | None) -> dict[str, tuple[dict[str, Any], Any]]:
    if db is None or not has_table(db, 'runtime_decisions'):
        return {}
    return {row['revision']: (json.loads(row['publication']), json.loads(row['result']))
            for row in db.exec_driver_sql('''
                SELECT revision, publication, result FROM runtime_decisions JOIN revisions USING (revision)
                WHERE (%s::text IS NULL OR revision = %s)
                  AND (%s::text IS NOT NULL OR (publication::json ->> 'source') IS DISTINCT FROM %s)
            ''', (revision, revision, revision, TEST_SOURCE)).mappings()}


def telegram_rows(db: Connection | None, revision: str | None = None) -> Iterator[dict[str, Any]]:
    if db is not None and has_table(db, 'revisions'):
        rows = db.exec_driver_sql("""
            SELECT revision, publication, status FROM revisions
            WHERE historical = 0
              AND ((publication::json ->> 'source') LIKE 'telegram:%%'
                   OR (%s::text IS NOT NULL AND (publication::json ->> 'source') = %s))
              AND (%s::text IS NULL OR revision = %s)
        """, (revision, TEST_SOURCE, revision, revision)).mappings()
        yield from map(dict, rows)


def event_rows(db: Connection | None, revision: str | None, *,
               include_unlinked: bool = False) -> dict[str, list[dict[str, Any]]]:
    if db is None or not has_table(db, 'event_decisions'):
        return {}
    events: dict[str, list[dict[str, Any]]] = {}
    for row in db.exec_driver_sql('''
        SELECT d.id, r.revision, linked, publication, links, details
        FROM (
            SELECT revision, json_array_length(links::json) > 0 AS linked,
                   CASE WHEN %s OR json_array_length(links::json) > 0 THEN publication END AS publication,
                   CASE WHEN %s OR json_array_length(links::json) > 0 THEN links END AS links
            FROM event_revisions WHERE (%s::text IS NULL OR revision = %s)
              AND (%s::text IS NOT NULL OR (publication::json ->> 'source') IS DISTINCT FROM %s)
        ) r JOIN event_decisions d USING (revision)
        ORDER BY d.id
    ''', (include_unlinked, include_unlinked, revision, revision, revision, TEST_SOURCE)).mappings():
        history = events.setdefault(row['revision'], [])
        if row['linked'] or include_unlinked:
            history.append(json.loads(row['details']) | {
                'decision_id': row['id'], 'links': json.loads(row['links']), 'publication': json.loads(row['publication']),
            })
    return events


def cycle_rows(db: Connection | None, account: str) -> list[dict[str, Any]]:
    if db is None or not has_table(db, 'sandbox_cycles'):
        return []
    return [dict(row) | {'terms': json.loads(row['terms'])} for row in db.exec_driver_sql(
        'SELECT id, terms, approval FROM sandbox_cycles WHERE account_id = %s', (account,),
    ).mappings()]


def archive_news(root: Path, runtime: dict[str, tuple[dict[str, Any], Any]],
                 events: dict[str, list[dict[str, Any]]]) -> Iterator[tuple[str, list[dict[str, Any]], Any]]:
    for key in runtime.keys() | events.keys():
        if not REVISION.fullmatch(key):
            continue
        if key in events:
            if events[key] and events[key][-1]['links']:
                yield key, events[key], runtime.get(key, ({}, {}))[1]
            continue
        publication, result = runtime[key]
        attempts = route_attempts(root / 'decisions' / key)
        for directory in reversed(attempts):
            route = artifact(directory / 'trace.json')
            if (route.get('status') == 'completed' and route.get('links')
                    and route.get('publication_revision_sha256') == publication_digest(publication)):
                yield key, [{'links': route['links'], 'publication': publication}], result
                break


def summary(key: str, event: dict[str, Any], result: dict[str, Any], contracts: set[str]) -> dict[str, Any]:
    publication = event['publication']
    return {'revision': key, 'event_id': event.get('event_id'),
            'at': result.get('at') or event.get('recorded_at') or publication.get('edited_at')
            or publication.get('published_at'),
            'status': result.get('status', event.get('kind', 'processing')), 'reason': result.get('reason'),
            'critic_status': result.get('critic_status'),
            'testing': publication.get('source') == TEST_SOURCE,
            'companies': sorted({link['company_id'] for link in event['links']}), 'contracts': sorted(contracts),
            'title': publication.get('text', '').strip()[:160]
            or ('Пост удалён' if publication.get('change') == 'delete' else 'Публикация без текста')}


def enqueue_test_news(root: Path, body: dict[str, Any]) -> str:
    if set(body) != {'text'}:
        raise ValueError('invalid_test_news')
    with Archive(root / 'publications') as archive:
        archive.initialize_runtime()
        return archive.enqueue_test(body['text']).revision_key()


def company_edition(row: dict[str, Any], event: dict[str, Any], binding: dict[str, Any] | None,
                    assessments: list[dict[str, Any]]) -> dict[str, Any]:
    publication = event['publication']
    return row | {'at': publication.get('edited_at') or publication.get('published_at'),
                  'publication': edition(publication), 'binding': binding, 'event_kind': event.get('kind'),
                  'assessments': assessments, 'has_trace': bool(event['links'])}


def remember_contract(contracts: dict[str, Any], item: dict[str, Any]) -> None:
    row = contracts.setdefault(item['contract_id'], {'company_id': item['company_id'], 'ticker': None})
    if row['company_id'] is None:
        row['company_id'] = item['company_id']
    if not row['ticker'] and item.get('ticker'):
        row['ticker'] = item['ticker']


def catalog_series(report: dict[str, Any]) -> dict[str, Any]:
    """Read the normalized futures and share identities from a diagnostic report."""
    try:
        operations = report['operations']
        future = operations['future']
        if future['availability'] != 'available':
            return {}
        data = future['data']
        uid, ticker, underlying = data['id'], data['ticker'], data['underlying_share_id']
        if not all(isinstance(value, str) and value for value in (uid, ticker, underlying)):
            return {}
        for share in operations['catalog']['data']:
            if share.get('share_id') == underlying and isinstance(share.get('company_id'), str):
                return {uid: {'company_id': share['company_id'], 'ticker': ticker}}
    except (AttributeError, KeyError, TypeError):
        pass
    return {}


class NewsQueries:
    def __init__(self, root: Path, catalog: dict[str, Any], series: dict[str, Any]) -> None:
        self._root = root
        self._catalog = catalog
        self._series = series

    def _linked_news(
        self, company: str, runtime: dict[str, tuple[dict[str, Any], Any]],
        history_by_revision: dict[str, list[dict[str, Any]]],
        companies: dict[str, Any], contracts: dict[str, dict[str, Any]],
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]], set[str]]:
        decisions = []
        publications = []
        linked_companies: set[str] = set()
        for key, history, result in archive_news(self._root, runtime, history_by_revision):
            current = history[-1]
            bindings = {link['company_id']: link for link in current['links']}
            linked_companies.update(bindings)
            assessments: dict[str, dict[str, Any]] = {}
            agent_proposal = result.get('proposal') or {}
            if company in bindings and agent_proposal.get('company_id') == company:
                assessments.update({check['contract_id']: check | {'at': result['at']}
                                    for check in agent_proposal.get('assessments', [])})
            directory = self._root / 'decisions' / key
            if bindings.keys() - companies.keys():
                saved_catalog = artifact(directory / 'route' / 'catalog.json')
                for owner in bindings.keys() - companies.keys():
                    if owner in saved_catalog:
                        companies[owner] = fields(saved_catalog[owner], 'names', 'tickers')
            selection = artifact(directory / 'instrument.json').get('selected')
            related_contracts = set()
            if selection:
                remember_contract(contracts, selection)
                related_contracts.add(selection['contract_id'])
            row = summary(key, current, result, related_contracts)
            decisions.append(row)
            if company in bindings:
                binding = fields(bindings[company], 'kind', 'basis', 'score', 'confidence')
                publications.append(company_edition(row, current, binding, list(assessments.values())))
        return decisions, publications, linked_companies

    @staticmethod
    def _add_unlinked_news(
        db: Connection, runtime: dict[str, tuple[dict[str, Any], Any]], decisions: list[dict[str, Any]],
    ) -> None:
        linked = {row['revision'] for row in decisions}
        for telegram in telegram_rows(db):
            key = telegram['revision']
            if key not in linked:
                publication, result = runtime.get(key) or (json.loads(telegram['publication']), {})
                decisions.append(summary(key, {'publication': publication, 'links': []},
                                         {'status': telegram['status']} | result, set()))

    @staticmethod
    def _add_related_editions(
        history_by_revision: dict[str, list[dict[str, Any]]], publications: list[dict[str, Any]],
    ) -> None:
        event_ids = {row['event_id'] for row in publications if row['event_id']}
        revisions = {row['revision'] for row in publications}
        for key, history in history_by_revision.items():
            if REVISION.fullmatch(key) and key not in revisions and history and history[-1]['event_id'] in event_ids:
                current = history[-1]
                publications.append(company_edition(summary(key, current, {}, set()), current, None, []))

    @staticmethod
    def _order_history(
        events: Connection, cycles: list[dict[str, Any]], company: str, contracts: dict[str, dict[str, Any]],
    ) -> list[dict[str, Any]]:
        orders = []
        for cycle in cycles:
            terms = cycle['terms']
            contract_id = terms['contract_id']
            owner = contracts.setdefault(contract_id, {'company_id': terms.get('company_id'), 'ticker': None})
            if not company or owner['company_id'] != company:
                continue
            intents: dict[str, dict[str, Any]] = {}
            for step in journal_events(events, cycle['id']):
                details = step['details']
                operation = details.get('operation_id')
                if step['kind'] == 'intent':
                    order = {'id': operation, 'contract_id': contract_id, 'action': details['action'],
                             'at': step['at'], 'status': 'intent'}
                    intents[operation] = order
                    orders.append(order)
                elif operation in intents:
                    intents[operation]['status'] = step['kind']
        return orders

    def feed(self, profile: dict[str, Any], company: str) -> dict[str, Any]:
        companies = dict(self._catalog)
        contracts = {key: dict(item) for key, item in self._series.items()}
        with (read_archive(self._root / 'publications') as db, read_archive(self._root / 'events') as events):
            cycles = cycle_rows(events, profile['account_id'])
            history_by_revision = event_rows(events, None, include_unlinked=bool(company))
            runtime = runtime_rows(db, None)
            decisions, publications, linked_companies = self._linked_news(
                company, runtime, history_by_revision, companies, contracts,
            )
            if not company:
                self._add_unlinked_news(db, runtime, decisions)
            if publications:
                self._add_related_editions(history_by_revision, publications)
            orders = self._order_history(events, cycles, company, contracts)
        for instrument in contracts.values():
            if company_id := instrument.get('company_id'):
                linked_companies.add(company_id)
        for company_id in linked_companies:
            companies.setdefault(company_id, {'names': [company_id], 'tickers': []})
        decisions.sort(key=lambda item: (item['at'] or '', item['revision']), reverse=True)
        publications.sort(key=lambda item: (item['at'] or '', item['revision']), reverse=True)
        orders.sort(key=lambda item: item['at'], reverse=True)
        return {'companies': companies, 'contracts': contracts, 'decisions': decisions,
                'publications': publications, 'orders': orders}


    def trace(self, account: str, key: str) -> dict[str, Any] | None:
        if not REVISION.fullmatch(key):
            return None
        with (read_archive(self._root / 'publications') as db, read_archive(self._root / 'events') as events):
            runtime = runtime_rows(db, key)
            history_by_revision = event_rows(events, key, include_unlinked=True)
            news = next(archive_news(self._root, runtime, history_by_revision), None)
            if news is not None:
                _, history, result = news
            else:
                row = next(telegram_rows(db, key), None)
                if row is None:
                    return None
                history = history_by_revision.get(key) or [{'publication': json.loads(row['publication']), 'links': []}]
                result = {'status': row['status']} | runtime.get(key, ({}, {}))[1]
            event = next((row for row in history if row.get('decision_id') == result.get('decision_id')), history[0])
            publication = edition(event['publication'])
            steps: list[dict[str, Any]] = []
            trace_usage: list[object] = []

            def step(id: str, kind: str, status: str, *, at: str | None = None, saved_at: str | None = None,
                     input: object = None, output: object = None, sort_at: str | None = None,
                     usage: list[object] | None = None) -> None:
                measurements = usage or []
                trace_usage.extend(measurements)
                steps.append({'id': id, 'kind': kind, 'status': status, 'at': at, 'saved_at': saved_at,
                              'input': input, 'output': output, 'usage': token_usage(measurements),
                              '_sort_at': sort_at or at or saved_at or '\uffff'})

            step('publication', 'publication', 'saved', at=publication.get('received_at'), output=publication)
            routed = False
            directory = self._root / 'decisions' / key
            agent = artifact(directory / TEAM_DIRECTORY / 'trace.json')
            for call in agent.get('calls', []):
                kind = call['kind']
                step(f'0/agent/{call["id"]}', kind if kind in {
                    'coordinator', 'tool_selection', 'analyst', 'critic', *TOOLS,
                } else 'agent_tool', call['status'], at=call.get('started_at'), input=call.get('input'),
                     output=fields(call, 'output', 'arguments', 'tool', 'tool_call_id', 'error', 'requested_model', 'actual_model',
                                   'provider', 'latency_ms', 'cost', 'usage', 'handoff_to'),
                     usage=[call.get('usage')] if kind in ('coordinator', 'tool_selection', 'analyst', 'critic')
                     and call['status'] != 'skipped' else None)
            for route in route_attempts(directory):
                running = route.name == 'route' and result.get('status') == 'processing'
                category_path = route / 'category.json'
                category = artifact(category_path)
                if category:
                    if category['status'] == 'processing' and not running:
                        category['status'] = 'skipped'
                    step(f'0/{route.name}-category', 'category', category['status'],
                         at=category.get('at'), saved_at=when(category_path, {}) or None,
                         output=category,
                         usage=[category.get('usage')]
                         if 'categories' in category and category['status'] != 'processing' else None)
                    if category['status'] != 'completed' or not category.get('candidates'):
                        continue
                path = route / 'trace.json'
                record = artifact(path)
                routed |= bool(record.get('links'))
                batches = [artifact(path) for path in sorted(route.glob('batch-*.json'))] or record.get('batches', [])
                if not record and not batches and not running:
                    continue
                catalog = artifact(route / 'catalog.json')
                step(f'0/{route.name}', 'route', record.get('status', 'processing' if running else 'skipped'),
                     at=record.get('at') or (batches[-1].get('at') if batches else None), saved_at=when(path, {}) or None,
                     input={'publication': publication, 'companies': {
                         company: catalog[company] for batch in batches for company in batch.get('company_ids', [])
                         if company in catalog
                     }}, output=fields(record, 'error', 'links', 'requested_model', 'actual_model') | {'batches': batches},
                     usage=[batch.get('usage') for batch in batches])
            instrument_path = directory / 'instrument.json'
            if selection := artifact(instrument_path):
                step('instrument', 'instrument', selection['status'], at=selection['at'],
                     saved_at=when(instrument_path, {}) or None, output=selection,
                     usage=[(selection.get('metadata') or {}).get('usage')]
                     if selection['status'] != 'processing' and (selection.get('candidates') or selection.get('selected'))
                     and selection.get('error') != 'too_many_contract_candidates' else None)
            if position := artifact(directory / 'position-status.json'):
                step('0/position-status', 'position', position['status'], at=position.get('at'),
                     output=fields(position, 'reason', 'started_at', 'held_contract_id'))
            if not routed and event['links']:
                step('bindings', 'route', 'saved', at=event.get('recorded_at'), output={'links': event['links']})
            if event.get('kind') != 'saved' and (event.get('event_id') or event.get('call')):
                call = event.get('call') or {}
                step('event', 'event', event['kind'], at=event.get('recorded_at'),
                     input=call.get('input') or {'publication': publication, 'search': event.get('search')},
                     output=fields(event, 'event_id', 'assessment', 'search', 'correction') | response(call) | {
                         'settings': fields(call.get('settings') or {}, 'aggregator', 'model', 'timeout_ms'),
                     }, usage=[call.get('usage')] if call else None)
            linked_cycle = None
            if events is not None:
                approval = persistent_path(directory / TEAM_DIRECTORY)
                for cycle in cycle_rows(events, account):
                    if cycle['approval'] != approval:
                        continue
                    linked_cycle = cycle['id']
                    records = list(journal_events(events, linked_cycle))
                    step('entry-reservation', 'risk', 'approved', output=cycle['terms'],
                         sort_at=records[0]['at'] if records else result.get('at'))
                    for item in records:
                        kind, details = item['kind'], item['details']
                        step(f'execution/{item["seq"]}', 'execution', kind, at=item['at'],
                             input=details if kind == 'intent' else None,
                             output=details if kind != 'intent' else None)
            if stage := result.get('stage'):
                step('outcome', stage, result['status'], at=result.get('at'),
                     output=fields(result, 'reason', 'proposal', 'critic_status', 'queue_wait_ms',
                                   'deadline_at', 'latency_ms'))
            steps[1:] = sorted(steps[1:], key=lambda item: item['_sort_at'])
            for item in steps:
                del item['_sort_at']
            return cast(dict[str, Any], visible(summary(key, event, result, set()) | {
                'publication': publication, 'steps': steps, 'cycle_id': linked_cycle,
                'usage': token_usage(trace_usage),
            }))

    def testing(self) -> dict[str, Any]:
        decisions = []
        with read_archive(self._root / 'publications') as db:
            if db is not None and has_table(db, 'runtime_decisions'):
                for row in db.exec_driver_sql("""
                    SELECT revision, publication, revisions.status, result
                    FROM revisions LEFT JOIN runtime_decisions USING (revision)
                    WHERE (publication::json ->> 'source') = %s
                    ORDER BY revisions.ordinal DESC LIMIT 20
                """, (TEST_SOURCE,)).mappings():
                    publication = json.loads(row['publication'])
                    result = json.loads(row['result']) if row['result'] else {'status': row['status']}
                    result.setdefault('at', publication['received_at'])
                    decisions.append(summary(row['revision'], {'publication': publication, 'links': []}, result, set()))
        return {'decisions': decisions}


    def history(self, before: int | None) -> dict[str, Any]:
        if not RevisionQueue.prepare_archive(self._root / 'publications'):
            return {'items': [], 'next': None}
        with read_archive(self._root / 'publications') as db:
            rows = db.exec_driver_sql("""
                SELECT revision, publication, result, d.ordinal
                FROM runtime_decisions d JOIN revisions USING (revision)
                WHERE runtime_done AND d.result::json ->> 'status' != 'processing'
                  AND (%s::bigint IS NULL OR (d.result::json ->> 'at', d.ordinal) < (
                      SELECT result::json ->> 'at', ordinal FROM runtime_decisions WHERE ordinal = %s
                  ))
                ORDER BY d.result::json ->> 'at' DESC, d.ordinal DESC LIMIT 51
            """, (before, before)).mappings().all()
        items: list[dict[str, Any]] = []
        if not rows:
            return {'items': items, 'next': None}
        with read_archive(self._root / 'events') as db:
            bindings = {
                row['revision']: json.loads(row['links'])
                for row in db.exec_driver_sql('SELECT revision, links FROM event_revisions WHERE revision = ANY(%s)',
                                             ([row['revision'] for row in rows[:50]],)).mappings()
            } if has_table(db, 'event_revisions') else {}
        for row in rows[:50]:
            publication = json.loads(row['publication'])
            result = json.loads(row['result'])
            revision = row['revision']
            links = bindings.get(revision, [])
            saved_catalog = (artifact(self._root / 'decisions' / revision / 'route' / 'catalog.json')
                             if REVISION.fullmatch(revision) and any(link['company_id'] not in self._catalog for link in links)
                             else {})
            companies = []
            for link in links:
                company_id = link['company_id']
                company = self._catalog.get(company_id) or saved_catalog.get(company_id)
                companies.append({'id': company_id, 'name': company['names'][0] if company else company_id,
                                  'kind': link['kind']})
            items.append(edition(publication) | fields(result, 'at', 'status', 'reason') |
                         {'revision': revision, 'companies': companies})
        return {'items': items, 'next': rows[49]['ordinal'] if len(rows) > 50 else None}
