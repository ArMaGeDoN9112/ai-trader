"""Compose the runtime with PostgreSQL, Telegram, model clients and T-Bank."""

from collections.abc import Awaitable, Callable, Iterator
from contextlib import ExitStack, contextmanager
from functools import partial
from pathlib import Path
from threading import Event
import json
from uuid import uuid4

import httpx

from news_futures.credentials import load_token
from news_futures.llm_clients.quota import QUOTA_PATH, OpenRouterQuota, QuotaTransport
from news_futures.llm_clients.chat import chat_model
from news_futures.llm_clients.decisions import choices
from news_futures.storage.locks import exclusive_operation
from news_futures.storage.migrate import require_migration
from news_futures.storage.runtime import PostgresRuntimeStorage
from news_futures.brokers.futures_catalog import fetch_catalog, save_catalog
from news_futures.brokers.tbank import TBankReader, TBankSandbox, limit_broker_read, sandbox_client
from news_futures.dataflows.telegram import configured_channels, default_session, run_telegram, session_path
from news_futures.config import RuntimeSettings, cycle_inputs, groq_models, load_settings
from news_futures.brokers.contracts import BrokerReader, SandboxBroker
from news_futures.llm_clients.contracts import AnalysisModels
from news_futures.runtime import Runtime, run
from news_futures.common.errors import RuntimeErrorInfo, error_code
from news_futures.dataflows.publications import utc_now


@contextmanager
def runtime_clients(settings: RuntimeSettings, *, run_id: str,
                    on_controls: Callable[..., None] | None = None, lane: str | None = None,
                    revision: str | None = None) -> Iterator[tuple[Runtime, httpx.Client]]:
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

        stop = Event()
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
    if on_phase is not None:
        on_phase('directory')
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    with ExitStack() as stack:
        if not stack.enter_context(exclusive_operation(settings.data_dir / 'runtime-lock')):
            if on_phase is not None:
                on_phase('directory_busy')
            raise RuntimeErrorInfo('serve уже работает с этим каталогом данных.')
        require_migration(settings.data_dir)
        if on_phase is not None:
            on_phase('broker')
        run_id = run_id or uuid4().hex
        def drain() -> None:
            with exclusive_operation(settings.publications, 'active-deliveries', wait=True):
                pass

        drain()
        stack.callback(drain)
        stack.enter_context(exclusive_operation(settings.publications, run_id))
        runtime, client = stack.enter_context(runtime_clients(settings, run_id=run_id,
                                                             on_controls=on_controls))
        from news_futures.delivery import RevisionProducer, revision_task
        from news_futures.storage.delivery import ROUTED
        from news_futures.storage.publications import Archive, queue_paused

        producer = RevisionProducer(settings, run_id, revision_task)
        last_applied = None

        def dispatch() -> None:
            nonlocal last_applied
            while not runtime.stop.is_set():
                applied = producer.publish_pending()
                if on_controls and applied and applied != last_applied:
                    on_controls(**applied)
                    last_applied = applied
                if not once:
                    return
                with Archive(settings.publications) as store:
                    remaining = store.db.exec_driver_sql(f"""
                        SELECT EXISTS (SELECT 1 FROM ({ROUTED}) q CROSS JOIN queue_controls
                            WHERE delivery='running' OR ((CASE target WHEN 'fresh' THEN fresh ELSE history END)>0
                                AND (delivery='sent' OR available_at<=now())))
                    """).scalar_one()
                    if not remaining or queue_paused(store.db):
                        runtime.failed = bool(store.db.exec_driver_sql("""
                            SELECT 1 FROM runtime_decisions JOIN revisions USING (revision)
                            WHERE runtime_done AND result::json->>'status'='failed'
                              AND publication::json->>'source'!='manual:test' AND (result::json->>'at')::timestamptz >= %s
                            LIMIT 1
                        """, (started_at,)).scalar())
                        return
                runtime.stop.wait(0.2)

        async def consume(process: Callable[[], Awaitable[None]]) -> int:
            return await run_telegram(
                source_channels, settings.publications, session, once, process=process,
                on_source=on_source, live_since=started_at,
            )

        def refresh_futures_catalog() -> None:
            try:
                save_catalog(settings.futures_catalog.parent, fetch_catalog(client, settings.futures_categories))
            except (httpx.HTTPError, OSError, ValueError, KeyError, TypeError) as error:
                print(json.dumps({'futures_catalog_error': error_code(error)}), flush=True)

        return await run(runtime, source_channels, once, consume=consume, dispatch=dispatch,
                         refresh_futures_catalog=refresh_futures_catalog, on_phase=on_phase)
