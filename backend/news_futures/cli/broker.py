from argparse import Namespace
import json
import logging
from pathlib import Path
import sys
from uuid import uuid4

from news_futures.common.errors import CredentialsError


def sandbox_diagnostics(args: Namespace) -> int:
    previous_logging = logging.root.manager.disable
    # MCP may log raw server payloads, including echoed credentials.
    logging.disable(logging.CRITICAL)
    try:
        import asyncio
        from news_futures.brokers.diagnostics import run_sandbox
        directory = args.directory or Path('.local/news-futures-04') / str(uuid4())
        report = asyncio.run(run_sandbox(args.config, directory))
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0 if report['status'] == 'data_confirmed' else 1
    except CredentialsError:
        raise
    except Exception:
        print('Sandbox: подключение или настройки не подтверждены. См. docs/runtime.md.', file=sys.stderr)
        return 1
    finally:
        logging.disable(previous_logging)


def futures_catalog(args: Namespace) -> int:
    import httpx
    from news_futures.brokers.futures_catalog import FuturesCatalogClient, save_catalog
    from news_futures.brokers.tbank import sandbox_client

    try:
        with sandbox_client(args.ca_file, read_only=True) as client:
            catalog = FuturesCatalogClient(client).fetch(args.config)
    except CredentialsError:
        raise
    except (httpx.HTTPError, KeyError, TypeError, ValueError):
        print('Не удалось прочитать каталог Т-Инвестиций. Проверьте подключение и токен песочницы.',
              file=sys.stderr)
        return 1
    summary = save_catalog(args.directory, catalog)
    print(json.dumps(summary | {'report': str((args.directory / 'groups.md').resolve())}))
    return 0


def company_descriptions(args: Namespace) -> int:
    import httpx
    from news_futures.brokers.company_descriptions import refresh_company_descriptions
    from news_futures.brokers.tbank import sandbox_client

    try:
        with sandbox_client(args.ca_file, read_only=True) as client:
            summary = refresh_company_descriptions(client, args.catalog, set(args.ticker))
    except (httpx.HTTPError, KeyError, TypeError) as error:
        print(f'Не удалось загрузить описания из Т-Инвестиций ({type(error).__name__}).', file=sys.stderr)
        return 1
    print(json.dumps(summary))
    return 0


def sandbox_trades(args: Namespace) -> int:
    from news_futures.storage.database import archive_exists
    from news_futures.storage.events import EventArchive
    from news_futures.storage.trades import trade_journal
    if not archive_exists(args.database, 'event_revisions'):
        raise ValueError('Архив событий не найден')
    with EventArchive(args.database) as events:
        print(json.dumps(trade_journal(events.db), ensure_ascii=False, indent=2))
    return 0


def sandbox_trade(args: Namespace) -> int:
    from news_futures.storage.database import archive_exists
    from news_futures.trading.sandbox import run_sandbox_trade
    if not archive_exists(args.database, 'event_revisions'):
        raise ValueError('Архив событий не найден')
    if args.action == 'start':
        if not args.allow_independent_stops:
            raise ValueError('Для входа требуется --allow-independent-stops')
        if args.approval is None or not args.company or not archive_exists(args.publications, 'revisions'):
            raise ValueError('Укажите --approval, --company и существующий архив --publications')
    elif args.approval is not None or args.company is not None:
        raise ValueError('--approval и --company используются только для start')
    try:
        result = run_sandbox_trade(
            account_id=args.account, contract_id=args.contract, company_id=args.company,
            database=args.database, ca_file=args.ca_file, approval=args.approval,
            publications=args.publications, close=args.action == 'close',
            allow_independent_stops=args.allow_independent_stops,
            transport=args.transport,
        )
    except CredentialsError:
        raise
    except Exception:
        print('Sandbox: подключение или настройки не подтверждены. См. docs/runtime.md.',
              file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 1 if result['status'] in ('blocked', 'rejected') else 0
