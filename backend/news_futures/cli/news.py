from argparse import Namespace
import json
from functools import partial
from pathlib import Path
import sys
from uuid import uuid4

from news_futures.common.errors import CredentialsError


def route(args: Namespace) -> int:
    try:
        from news_futures.llm_clients.decisions import choices
        from news_futures.agents.routing import DecisionsSettings, route_publication
        directory = args.directory or Path('.local/news-futures-05') / str(uuid4())
        routing = DecisionsSettings.model_validate_json(args.config.read_bytes())
        trace = route_publication(routing, args.publication, args.catalog, directory,
                                  decisions=partial(choices, transport=routing.transport, aggregator=routing.aggregator))
        print(json.dumps({
            'status': trace['status'], 'error': trace['error'],
            'trace_file': str((directory / 'trace.json').resolve()),
        }, ensure_ascii=False, indent=2))
        return 0 if trace['status'] == 'completed' else 1
    except Exception as error:
        print(f'Маршрутизация: {type(error).__name__}. См. docs/runtime.md.', file=sys.stderr)
        return 1


def entry_reason(args: Namespace) -> int:
    from psycopg import Error
    from sqlalchemy.exc import SQLAlchemyError
    from news_futures.common.errors import StorageError
    from news_futures.schemas.company import EntryReason
    from news_futures.storage.events import EventArchive
    try:
        entry = EntryReason.model_validate_json(args.record.read_bytes())
    except ValueError as error:
        raise ValueError('Проверьте формат причины входа в docs/runtime.md#путь-публикации-и-полномочия') from error
    try:
        with EventArchive(args.database) as events, events.transaction(immediate=True):
            events.save_entry_reason(entry)
    except (Error, SQLAlchemyError, StorageError) as error:
        raise ValueError('Не удалось сохранить причину входа в базе событий') from error
    print('Причина входа сохранена.')
    return 0


def telegram(args: Namespace) -> int:
    import asyncio
    from news_futures.dataflows.telegram import default_session, login_telegram, run_telegram
    try:
        session = args.session or default_session()
        if args.command == 'telegram-login':
            return asyncio.run(login_telegram(session))
        return asyncio.run(run_telegram(args.config, args.database, session, args.once))
    except KeyboardInterrupt:
        return 130
    except CredentialsError:
        raise
    except Exception as error:
        print(f'Telegram: {type(error).__name__}. См. локальную инструкцию README.', file=sys.stderr)
        return 1


def publications(args: Namespace) -> int:
    from news_futures.storage.database import archive_exists
    from news_futures.storage.publications import Archive
    if not archive_exists(args.database, 'revisions'):
        raise ValueError('Архив не найден')
    archive = Archive(args.database)
    try:
        print(json.dumps(archive.report(), ensure_ascii=False, indent=2))
    finally:
        archive.db.close()
    return 0


def events(args: Namespace) -> int:
    from news_futures.storage.database import archive_exists
    from news_futures.llm_clients.chat import chat_model
    from news_futures.storage.events import EventArchive
    from news_futures.agents.events import correct_event, event_report, match_route
    if args.command != 'event-match' and not archive_exists(args.database, 'event_revisions'):
        raise ValueError('Архив событий не найден')
    with EventArchive(args.database) as events:
        if args.command == 'event-match':
            event_result = match_route(events, args.directory, args.config, model_factory=chat_model)
        elif args.command == 'events':
            event_result = event_report(events, args.company)
        else:
            event_result = correct_event(events, args.revision, args.kind, args.event, args.reason)
    print(json.dumps(event_result, ensure_ascii=False, indent=2))
    return 1 if event_result.get('kind') == 'model_error' else 0
