"""Checkpointed LangGraph workflow for one publication revision."""

from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta
import json
from pathlib import Path
from threading import Event
from typing import Any, TypedDict, cast
from uuid import uuid4

from langchain_core.language_models import BaseChatModel
from langchain_core.runnables import RunnableConfig, RunnableLambda
from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.graph import END, START, StateGraph
from langsmith import tracing_context
from pydantic import TypeAdapter

from news_futures.agents.decisions import news_record
from news_futures.agents.events import match_route
from news_futures.agents.routing import DecisionsSettings, route_publication, select_contract
from news_futures.agents.schemas import EventEvidence
from news_futures.agents.analysis import AnalysisRun, TEAM_DIRECTORY
from news_futures.common.artifact_paths import market_path
from news_futures.config import RuntimeSettings
from news_futures.brokers.contracts import MarketReading, NoSupportedFutures, ReadCandles, ReadComparison, ReadMarket
from news_futures.llm_clients.contracts import AnalysisModels, BatchDecision, Choose
from news_futures.storage.contracts import EventStore, PublicationStore, RuntimeStorage
from news_futures.common.artifacts import move_artifact, replace_json
from news_futures.common.errors import RuntimeErrorInfo, Rejected, error_code
from news_futures.schemas.company import OpenPosition
from news_futures.schemas.contracts import RoleSettings, Settings
from news_futures.dataflows.publications import TEST_SOURCE, publication_digest, utc_now
from news_futures.trading.sizing import MAX_NEWS_AGE


class Shutdown(Exception):
    pass


class StageFailure(RuntimeErrorInfo):
    def __init__(self, stage: str, reason: str):
        super().__init__(reason)
        self.stage = stage


class SignalExpired(Exception):
    pass


def signal_deadline(settings: RuntimeSettings, publication: dict[str, Any]) -> datetime:
    return min(datetime.fromisoformat(publication['received_at']) + timedelta(seconds=settings.signal_timeout_seconds),
               datetime.fromisoformat(publication['published_at']) + MAX_NEWS_AGE)


class NewsState(TypedDict, total=False):
    stage: str
    status: str
    reason: str | None
    decision_id: int
    affected: list[str]
    selected_contract_id: str
    held_contract_id: str
    proposal: dict[str, Any] | None
    critic_status: str
    observation_id: str
    decided_at: str


class RevisionWorkflow:
    def __init__(
        self,
        settings: RuntimeSettings, directory: Path, publication: dict[str, Any], revision: str, *,
        contracts: dict[str, str], read_market: ReadMarket, read_candles: ReadCandles,
        read_comparison: ReadComparison, deadline: datetime,
        current_position: Callable[[], OpenPosition | None],
        stop: Event, models: AnalysisModels, storage: RuntimeStorage, context_only: bool = False,
    ) -> None:
        self.settings = settings
        self.directory = directory
        self.publication = publication
        self.revision = revision
        self.contracts = contracts
        self.read_market = read_market
        self.read_candles = read_candles
        self.read_comparison = read_comparison
        self.deadline = deadline
        self.current_position = current_position
        self.stop = stop
        self.models = models
        self.storage = storage
        self.context_only = context_only
        self.testing_revision = revision if publication['source'] == TEST_SOURCE else None
        self.routing = DecisionsSettings.model_validate_json((directory / 'decisions.json').read_bytes())

    def _remaining(self) -> float:
        if self.stop.is_set():
            raise Shutdown
        seconds = (self.deadline - utc_now()).total_seconds()
        if seconds <= 0:
            raise SignalExpired
        return seconds

    @contextmanager
    def _decisions(self) -> Iterator[Choose]:
        self._remaining()
        with self.models.decisions(transport=self.routing.transport, aggregator=self.routing.aggregator) as choose:
            def bounded(model: str, questions: dict[str, Any], state: dict[str, Any], keys: dict[str, str], *,
                        timeout: float) -> BatchDecision:
                result = choose(model, questions, state, keys, timeout=min(timeout, self._remaining()))
                self._remaining()
                return result
            yield bounded

    def _chat(self, role: RoleSettings) -> BaseChatModel:
        budget_ms = max(1, int(self._remaining() * 1000))
        return self.models.chat(role.model_copy(update={'timeout_ms': min(role.timeout_ms, budget_ms)}))

    def _check_current(self, decision_id: int, archive: PublicationStore, events: EventStore) -> str | None:
        latest = archive.latest_revision(self.publication['id'])
        if latest is None or latest['revision'] != self.revision:
            return 'publication_revision_superseded'
        if self.current_position():
            return 'position_already_open'
        if events.current_decision_id(self.revision) != decision_id:
            return 'event_decision_superseded'
        return None

    def _observe(self, uid: str, timeout: float, current: Callable[[], str | None]) -> MarketReading:
        def capture() -> MarketReading:
            return self.read_market(uid, min(timeout, self._remaining()))

        with ThreadPoolExecutor(max_workers=1) as pool:
            market = pool.submit(capture)
            if reason := current():
                market.cancel()
                raise Rejected(reason)
            reading = market.result()
        self._remaining()
        if reason := current():
            raise Rejected(reason)
        observation = reading.observation
        if (observation.contract_id != uid or len(reading.snapshot.instruments) != 1
                or reading.snapshot.instruments[0].contract_id != uid
                or reading.snapshot.instruments[0].market != observation.market
                or reading.snapshot.instruments[0].market_observation_id != observation.id):
            raise ValueError('market_observation_mismatch')
        path = market_path(self.directory, observation.id)
        path.parent.mkdir(exist_ok=True)
        replace_json(path, observation.model_dump(mode='json'))
        return reading

    @contextmanager
    def _routing_decisions(self) -> Iterator[Choose]:
        with self.models.decisions(transport=self.routing.transport, aggregator=self.routing.aggregator) as choose:
            cache = self.directory / 'routing-responses'
            cache.mkdir(exist_ok=True)
            adapter = TypeAdapter(BatchDecision)

            def saved_choice(model: str, questions: dict[str, Any], state: dict[str, Any], keys: dict[str, str], *,
                             timeout: float) -> BatchDecision:
                key = publication_digest(dict(model=model, questions=questions, state=state, keys=keys))
                path = cache / f'{key}.json'
                if path.exists():
                    return adapter.validate_json(path.read_bytes())
                response = choose(model, questions, state, keys, timeout=timeout)
                if response.error is None:
                    replace_json(path, adapter.dump_python(response, mode='json'))
                return response

            yield saved_choice

    def _route(self, _: NewsState) -> NewsState:
        route_dir = self.directory / 'route'
        if route_dir.exists():
            move_artifact(route_dir, self.directory / f'route-interrupted-{uuid4().hex}')
        position = self.current_position()
        routed = route_publication(self.routing, self.directory / 'publication.json',
                                   self.directory / 'catalog.json', route_dir,
                                   decisions=self._routing_decisions,
                                   futures_catalog=self.directory / 'futures-catalog.json',
                                   position_company=self.contracts.get(position.contract_id) if position else None)
        if routed['status'] != 'completed':
            return {'status': 'failed', 'reason': routed['error'],
                    'stage': 'category' if routed['candidate_count'] is None else 'route'}
        if routed['candidate_count'] == 0 and not self.context_only and utc_now() < self.deadline:
            return {'status': 'skipped', 'reason': 'no_category_candidates', 'stage': 'category'}
        return {'status': 'continue'}

    def _record_route(self, _: NewsState) -> NewsState:
        with self.storage.events(testing_revision=self.testing_revision) as events:
            event = match_route(events, self.directory / 'route')
        replace_json(self.directory / 'event.json', event)
        affected = event['analysis_company_ids']
        result: NewsState = {'decision_id': event['decision_id'], 'affected': affected}
        if self.context_only or utc_now() >= self.deadline:
            return result | {'status': 'context_only', 'stage': 'event'}
        if event['kind'] == 'repeat':
            return result | {'status': 'skipped', 'reason': 'repeat', 'stage': 'event'}
        if not affected:
            return result | {'status': 'skipped', 'reason': 'no_company_link'}
        if not set(affected).intersection(self.contracts.values()):
            return result | {'status': 'skipped', 'reason': 'no_listed_futures'}
        return result

    def _prepare(self, state: NewsState) -> NewsState:
        with self.storage.publications() as archive:
            latest = archive.latest_revision(self.publication['id'])
            if latest is None or latest['revision'] != self.revision:
                return {'status': 'skipped', 'reason': 'publication_revision_superseded'}
            if self.testing_revision is None and archive.historical_reprint(self.publication['text'], self.publication['published_at']):
                return {'status': 'skipped', 'reason': 'historical_reprint'}
        position = self.current_position()
        if position:
            contract = position.contract_id
            reason = ('position_already_open' if self.contracts.get(contract) in state['affected']
                      else 'account_position_limit')
            return {'status': 'skipped', 'reason': reason, 'held_contract_id': contract}
        return {}

    def _instrument(self, state: NewsState) -> NewsState:
        if selected := state.get('selected_contract_id'):
            return {} if selected in self.contracts else {'status': 'skipped', 'reason': 'no_suitable_contract'}
        selection = select_contract(self.directory, self.publication['text'], {
            uid: company for uid, company in self.contracts.items() if company in state['affected']
        }, self._decisions)
        if selection['error']:
            return {'status': 'failed', 'reason': selection['error']}
        if selection['selected'] is None:
            return {'status': 'skipped', 'reason': 'no_suitable_contract'}
        return {'selected_contract_id': selection['selected']['contract_id']}

    def _agent(self, state: NewsState, checkpointer: BaseCheckpointSaver[str]) -> NewsState:
        event = EventEvidence.model_validate(news_record(json.loads((self.directory / 'event.json').read_bytes())))
        uid = state['selected_contract_id']
        with self.storage.events(testing_revision=self.testing_revision) as events, self.storage.publications() as archive:
            def current() -> str | None:
                return self._check_current(event.decision_id, archive, events)

            def check_stop() -> None:
                if self.stop.is_set():
                    raise Shutdown

            outcome = AnalysisRun(
                self.directory, self.revision, event, self.settings.account_id, {uid: self.contracts[uid]}, events,
                lambda contract, timeout: self._observe(contract, timeout, current), current,
                check_stop, checkpointer, Settings.model_validate_json((self.directory / 'review.json').read_bytes()),
                self.settings.coordinator,
                self.settings.agent_limits, self._chat, deadline=self.deadline, read_candles=self.read_candles, read_comparison=self.read_comparison,
                received_at=datetime.fromisoformat(self.publication['received_at']),
            ).run()
            result: NewsState = {'status': outcome.status, 'reason': outcome.reason}
            if outcome.proposal is not None:
                result['proposal'] = outcome.proposal.model_dump(mode='json')
            if outcome.critic_status is not None:
                result['critic_status'] = outcome.critic_status
            if outcome.observation_id is not None:
                result['observation_id'] = outcome.observation_id
            return result

    def _audited(self, stage: str, node: Callable[[NewsState], NewsState]) -> RunnableLambda[NewsState, dict[str, Any]]:
        def note(record: dict[str, Any]) -> None:
            if stage not in ('route', 'instrument'):
                try:
                    replace_json(self.directory / f'{stage}-status.json', record)
                except OSError:
                    # Stage markers are supplementary to the checkpoint and the decision record.
                    pass

        def invoke(state: NewsState) -> dict[str, Any]:
            if self.stop.is_set():
                raise Shutdown
            started = utc_now().isoformat()
            note({'at': started, 'status': 'processing'})
            try:
                if stage != 'route':
                    self._remaining()
                updates = node(state)
                if self.stop.is_set():
                    raise Shutdown
                completed = utc_now()
                if stage != 'route' and completed >= self.deadline:
                    raise SignalExpired
                if updates.get('proposal') is not None:
                    updates['decided_at'] = completed.isoformat()
            except Shutdown:
                raise
            except SignalExpired:
                updates = {'status': 'skipped', 'reason': 'signal_deadline'}
            except Exception as error:
                if self.stop.is_set():
                    raise Shutdown from error
                if stage != 'route' and utc_now() >= self.deadline:
                    updates = {'status': 'skipped', 'reason': 'signal_deadline'}
                else:
                    updates = {'status': 'failed', 'reason': error_code(error)}
            updates.setdefault('stage', stage)
            note({'at': utc_now().isoformat(), 'started_at': started,
                  'status': updates.get('status', 'completed'), 'reason': updates.get('reason'),
                  **({'held_contract_id': updates['held_contract_id']} if 'held_contract_id' in updates else {})})
            if updates.get('status') == 'failed':
                raise StageFailure(updates['stage'], str(updates['reason']))
            return dict(updates)
        return RunnableLambda(invoke)

    def run(self) -> NewsState:
        with self.storage.checkpoints() as checkpointer:
            graph: StateGraph[NewsState, None, NewsState, NewsState] = StateGraph(NewsState)
            graph.add_node('route', self._audited('route', self._route))
            graph.add_node('event', self._audited('route', self._record_route))
            graph.add_node('position', self._audited('position', self._prepare))
            graph.add_node('instrument', self._audited('instrument', self._instrument))
            graph.add_node('agent', self._audited('agent', lambda state: self._agent(state, checkpointer)))
            graph.add_edge(START, 'route')
            graph.add_conditional_edges('route', lambda state: 'event' if state['status'] == 'continue' else END)
            graph.add_conditional_edges('event', lambda state: 'position' if state['status'] == 'continue' else END)
            graph.add_conditional_edges('position', lambda state: 'instrument' if state['status'] == 'continue' else END)
            graph.add_conditional_edges('instrument', lambda state: 'agent' if state['status'] == 'continue' else END)
            graph.add_edge('agent', END)
            config: RunnableConfig = {
                'configurable': {'thread_id': f'{self.revision}:workflow:{TEAM_DIRECTORY}' + (':context' if self.context_only else '')},
            }
            with tracing_context(enabled=False):
                compiled = graph.compile(checkpointer=checkpointer)
                saved = compiled.get_state(config)
                if saved.values.get('status') == 'failed' and saved.parent_config:
                    config = compiled.update_state(saved.parent_config, None, as_node='__copy__')
                    saved = compiled.get_state(config)
                if saved.created_at and not saved.next:
                    return cast(NewsState, saved.values)
                return cast(NewsState, compiled.invoke(
                    None if saved.created_at else {'status': 'continue'}, config, durability='sync',
                ))
