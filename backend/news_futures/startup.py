"""Compose the runtime with PostgreSQL, Telegram, model clients and T-Bank."""

import asyncio
from collections.abc import Awaitable, Callable, Iterator
from contextlib import AbstractContextManager, ExitStack, contextmanager
from datetime import datetime
from functools import partial
from pathlib import Path
from threading import Event
from typing import Any
import json
from uuid import uuid4

import httpx

from news_futures.credentials import load_token
from news_futures.common.paths import QUOTA_PATH
from news_futures.llm_clients.quota import OpenRouterQuota, QuotaTransport
from news_futures.llm_clients.chat import chat_model
from news_futures.llm_clients.decisions import choices
from news_futures.storage.locks import exclusive_operation
from news_futures.storage.migrate import require_migration
from news_futures.storage.runtime import PostgresRuntimeStorage
from news_futures.brokers.futures_catalog import FuturesCatalogClient, save_catalog
from news_futures.brokers.tbank import TBankReader, TBankSandbox, limit_broker_read, sandbox_client
from news_futures.dataflows.telegram import configured_channels, default_session, run_telegram, session_path
from news_futures.config import RuntimeSettings, cycle_inputs, groq_models, load_settings
from news_futures.brokers.contracts import BrokerReader, SandboxBroker
from news_futures.llm_clients.contracts import AnalysisModels
from news_futures.runtime import Runtime
from news_futures.storage.delivery import RevisionQueue
from news_futures.storage.publications import Archive
from news_futures.common.errors import RuntimeErrorInfo, error_code
from news_futures.dataflows.publications import utc_now


@contextmanager
def runtime_clients(settings: RuntimeSettings, *, run_id: str,
                    on_controls: Callable[..., None] | None = None, lane: str | None = None,
                    revision: str | None = None, stop: Event | None = None) -> Iterator[tuple[Runtime, httpx.Client]]:
    use_mcp = settings.order_transport == 'mcp'
    if use_mcp:
        from news_futures.brokers.mcp_orders import TBankMCPReader, TBankMCPSandbox
    with ExitStack() as stack:
        client = stack.enter_context(sandbox_client(settings.ca_file, read_only=use_mcp or settings.mode == 'observation'))

        def reader(contract: str, company: str | None) -> BrokerReader:
            if use_mcp:
                return TBankMCPReader(client, settings.account_id, contract, company, settings.ca_file)
            return TBankReader(client, settings.account_id, contract, company)

        def broker(contract: str, company: str | None) -> SandboxBroker:
            if use_mcp:
                return TBankMCPSandbox(client, settings.account_id, contract, company, settings.ca_file)
            return TBankSandbox(client, settings.account_id, contract, company)

        stop = stop if stop is not None else Event()
        quota = OpenRouterQuota(QUOTA_PATH, stop, lane or 'fresh', settings.publications if lane else None, revision)
        openrouter_client = stack.enter_context(httpx.Client(transport=QuotaTransport(quota)))
        models = AnalysisModels(partial(chat_model, openrouter_client=openrouter_client), partial(choices, quota=quota))
        runtime = Runtime(settings, reader, broker if settings.mode == 'sandbox' else None,
                          stop=stop, models=models, storage=PostgresRuntimeStorage(settings),
                          read_limit=limit_broker_read,
                          run_id=run_id, on_controls=on_controls)

        yield runtime, client


async def run_runtime(
    config: Path | RuntimeSettings, once: bool, *,
    run_id: str | None = None, channels: list[str] | None = None,
    on_phase: Callable[[str], None] | None = None,
    on_source: Callable[[str, bool, int], None] | None = None,
    on_controls: Callable[..., None] | None = None,
) -> int:
    started_at = utc_now()
    settings = load_settings(config) if isinstance(config, Path) else config
    cycle_inputs(settings)
    groq_models(settings)
    try:
        source_channels = configured_channels(settings.sources) if channels is None else channels
        session = session_path(settings.session or default_session())
    except (OSError, ValueError, TypeError, KeyError) as error:
        raise RuntimeErrorInfo('Проверьте sources и внешний путь к session.') from error
    load_token(settings.chat_aggregator, 'api_key')
    from news_futures.delivery import RevisionProducer, revision_task

    run_id = run_id or uuid4().hex
    stop = Event()
    clients = runtime_clients(settings, run_id=run_id, on_controls=on_controls, stop=stop)
    producer = RevisionProducer(settings, run_id, revision_task)

    async def consume(process: Callable[[], Awaitable[None]]) -> int:
        return await run_telegram(
            source_channels, settings.publications, session, once, process=process,
            on_source=on_source, live_since=started_at,
        )

    return await RuntimeSession(
        settings, run_id, once, started_at, source_channels, stop, clients=clients,
        publish_pending=producer.publish_pending, consume=consume, on_phase=on_phase, on_controls=on_controls,
    ).run()


class RuntimeSession:
    def __init__(
        self, settings: RuntimeSettings, run_id: str, once: bool, started_at: datetime,
        channels: list[str], stop: Event, *,
        clients: AbstractContextManager[tuple[Runtime, httpx.Client]],
        publish_pending: Callable[[], dict[str, Any] | None],
        consume: Callable[[Callable[[], Awaitable[None]]], Awaitable[int]],
        on_phase: Callable[[str], None] | None, on_controls: Callable[..., None] | None,
    ) -> None:
        self.settings = settings
        self.run_id = run_id
        self.once = once
        self.started_at = started_at
        self.channels = channels
        self.stop = stop
        self._clients = clients
        self._publish_pending = publish_pending
        self._consume = consume
        self.on_phase = on_phase
        self.on_controls = on_controls

    def _phase(self, phase: str) -> None:
        if self.on_phase is not None:
            self.on_phase(phase)

    def _drain(self) -> None:
        with exclusive_operation(self.settings.publications, 'active-deliveries', wait=True):
            pass

    async def run(self) -> int:
        settings = self.settings
        self._phase('directory')
        settings.data_dir.mkdir(parents=True, exist_ok=True)
        with ExitStack() as stack:
            if not stack.enter_context(exclusive_operation(settings.data_dir / 'runtime-lock')):
                self._phase('directory_busy')
                raise RuntimeErrorInfo('serve уже работает с этим каталогом данных.')
            require_migration(settings.data_dir)
            self._phase('broker')
            self._drain()
            stack.callback(self._drain)
            stack.enter_context(exclusive_operation(settings.publications, self.run_id))
            runtime, client = stack.enter_context(self._clients)
            return await self._run(runtime, client)

    async def _in_worker(self, action: Callable[[], None]) -> None:
        task = asyncio.create_task(asyncio.to_thread(action))
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            self.stop.set()
            await task
            raise

    async def _monitor(self, runtime: Runtime) -> None:
        loop = asyncio.get_running_loop()
        interval = self.settings.broker_refresh_seconds
        next_check = 0.0
        while not self.stop.is_set():
            try:
                if loop.time() >= next_check:
                    await self._in_worker(runtime.refresh)
                    next_check = loop.time() + interval
                elif self.on_controls is not None:
                    await self._in_worker(runtime.poll_controls)
            except Exception as error:
                print(json.dumps({'broker_monitor_error': error_code(error)}), flush=True)
            await asyncio.sleep(min(1, interval) if self.on_controls is not None else interval)

    def _refresh_catalog(self, catalog: FuturesCatalogClient) -> None:
        settings = self.settings
        try:
            save_catalog(settings.futures_catalog.parent, catalog.fetch(settings.futures_categories))
        except (httpx.HTTPError, OSError, ValueError, KeyError, TypeError) as error:
            print(json.dumps({'futures_catalog_error': error_code(error)}), flush=True)

    async def _refresh_catalog_periodically(self, refresh: Callable[[], None]) -> None:
        while not self.stop.is_set():
            await asyncio.sleep(self.settings.futures_refresh_seconds)
            await self._in_worker(refresh)

    async def _run(self, runtime: Runtime, client: httpx.Client) -> int:
        settings = self.settings
        with runtime.storage.publications() as archive:
            archive.initialize_runtime()
            print(json.dumps({'mode': settings.mode, 'sources': self.channels, 'account_id': settings.account_id},
                             ensure_ascii=False), flush=True)

        last_applied = None
        failed = False
        sources_ready = False

        def dispatch() -> None:
            nonlocal last_applied, failed
            while not self.stop.is_set():
                applied = self._publish_pending()
                if self.on_controls and applied and applied != last_applied:
                    self.on_controls(**applied)
                    last_applied = applied
                if not self.once:
                    return
                with Archive(settings.publications) as store:
                    queue = RevisionQueue(store)
                    if not queue.has_dispatchable_work():
                        failed = queue.has_failures_since(self.started_at)
                        return
                self.stop.wait(0.2)

        async def process() -> None:
            nonlocal sources_ready
            if not sources_ready:
                sources_ready = True
                self._phase('running')
                await self._in_worker(runtime.refresh)
            await self._in_worker(dispatch)

        refresh_catalog = partial(self._refresh_catalog, FuturesCatalogClient(client))
        background_tasks: list[asyncio.Task[None]] = []
        try:
            await self._in_worker(runtime.refresh)
            await self._in_worker(refresh_catalog)
            if not self.once:
                background_tasks.append(asyncio.create_task(self._refresh_catalog_periodically(refresh_catalog)))
                background_tasks.append(asyncio.create_task(self._monitor(runtime)))
            self._phase('sources')
            source_code = await self._consume(process)
            if self.once:
                await self._in_worker(runtime.refresh)
            return source_code or int(failed)
        finally:
            self.stop.set()
            for task in background_tasks:
                task.cancel()
            await asyncio.gather(*background_tasks, return_exceptions=True)
