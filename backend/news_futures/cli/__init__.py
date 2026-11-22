import argparse
from collections.abc import Callable
from pathlib import Path
import sys

from news_futures.cli import broker, news, runtime, simulation
from news_futures.common.paths import (
    DECISIONS_SETTINGS, EVENT_SETTINGS, FUTURES_CATEGORIES, SANDBOX_SETTINGS, TELEGRAM_SOURCES,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description='news-futures: контрольные сценарии.')
    commands = parser.add_subparsers(dest='command', required=True)
    sandbox_command = commands.add_parser('sandbox-diagnostics', help='Диагностика sandbox MCP без заявок')
    sandbox_command.set_defaults(handler=broker.sandbox_diagnostics)
    sandbox_command.add_argument('directory', nargs='?', type=Path)
    sandbox_command.add_argument('--config', type=Path, default=SANDBOX_SETTINGS)
    futures_command = commands.add_parser('futures-catalog', help='Выгрузить каталог фьючерсов по категориям')
    futures_command.set_defaults(handler=broker.futures_catalog)
    futures_command.add_argument('directory', type=Path)
    futures_command.add_argument('--ca-file', type=Path)
    futures_command.add_argument('--config', type=Path, default=FUTURES_CATEGORIES)
    descriptions_command = commands.add_parser('company-descriptions', help='Обновить описания компаний в каталоге')
    descriptions_command.set_defaults(handler=broker.company_descriptions)
    descriptions_command.add_argument('catalog', type=Path)
    descriptions_command.add_argument('--ticker', nargs='+', default=[])
    descriptions_command.add_argument('--ca-file', type=Path)
    run_command = commands.add_parser('run', help='Сохранить новый контрольный запуск')
    run_command.set_defaults(handler=simulation.run)
    run_command.add_argument('directory', nargs='?', type=Path)
    show_command = commands.add_parser('show', help='Прочитать сохранённую трассу')
    show_command.set_defaults(handler=simulation.show)
    show_command.add_argument('directory', type=Path)
    replay_command = commands.add_parser('replay', help='Оценить исходы сохранённых прогнозов по наблюдениям рынка')
    replay_command.set_defaults(handler=simulation.replay)
    replay_command.add_argument('decisions', type=Path)
    replay_command.add_argument('--quotes', type=Path, required=True)
    replay_command.add_argument('--max-outcome-lag-seconds', type=int, required=True)
    route_command = commands.add_parser('route', help='Привязки публикации к компаниям через OpenRouter')
    route_command.set_defaults(handler=news.route)
    route_command.add_argument('directory', nargs='?', type=Path)
    route_command.add_argument('--publication', type=Path, required=True)
    route_command.add_argument('--catalog', type=Path, required=True)
    route_command.add_argument('--config', type=Path, default=DECISIONS_SETTINGS)
    login_command = commands.add_parser('telegram-login', help='Локальная пользовательская авторизация')
    login_command.set_defaults(handler=news.telegram)
    login_command.add_argument('--session', type=Path)
    telegram_command = commands.add_parser('telegram', help='Непрерывный приём Telegram, обработка — имитация')
    telegram_command.set_defaults(handler=news.telegram)
    telegram_command.add_argument('--session', type=Path)
    telegram_command.add_argument('--config', type=Path, default=TELEGRAM_SOURCES)
    telegram_command.add_argument('--database', type=Path, default=Path('.local/telegram/archive'))
    telegram_command.add_argument('--once', action='store_true', help='История и все доступные изменения, затем выход')
    archive_command = commands.add_parser('publications', help='Прочитать архив, редакции и статусы')
    archive_command.set_defaults(handler=news.publications)
    archive_command.add_argument('--database', type=Path, default=Path('.local/telegram/archive'))
    match_command = commands.add_parser('event-match', help='Сопоставить редакцию из трассы route с событием')
    match_command.set_defaults(handler=news.events)
    match_command.add_argument('directory', type=Path)
    match_command.add_argument('--config', type=Path, default=EVENT_SETTINGS)
    events_command = commands.add_parser('events', help='Показать историю событий и контекст компаний')
    events_command.set_defaults(handler=news.events)
    events_command.add_argument('--company')
    correct_command = commands.add_parser('event-correct', help='Записать исправление сопоставления')
    correct_command.set_defaults(handler=news.events)
    correct_command.add_argument('revision')
    correct_command.add_argument('--kind', choices=('separate', 'repeat', 'update'), required=True)
    correct_command.add_argument('--event')
    correct_command.add_argument('--reason', required=True)
    reason_command = commands.add_parser('entry-reason', help='Сохранить исходную причину входа в позицию')
    reason_command.set_defaults(handler=news.entry_reason)
    reason_command.add_argument('record', type=Path)
    trades_command = commands.add_parser('sandbox-trades', help='Показать журнал сделок в песочнице')
    trades_command.set_defaults(handler=broker.sandbox_trades)
    serve_command = commands.add_parser('serve', help='Непрерывный цикл от новости до решения')
    serve_command.set_defaults(handler=runtime.serve)
    serve_command.add_argument('config', type=Path)
    serve_command.add_argument('--once', action='store_true', help='Получить доступные новости и обработать очередь')
    operator_command = commands.add_parser('operator-api', help='API панели и управление обработчиком')
    operator_command.set_defaults(handler=runtime.operator_api, parser=operator_command)
    operator_command.add_argument('config', type=Path)
    operator_command.add_argument('--port', type=int, default=8765)
    operator_command.add_argument('--bind', choices=('127.0.0.1', '0.0.0.0'), default='127.0.0.1')
    operator_command.add_argument('--frontend', type=Path)
    migration_command = commands.add_parser('migrate-sqlite', help='Перенести хранилища runtime в PostgreSQL')
    migration_command.set_defaults(handler=runtime.migrate_sqlite)
    migration_command.add_argument('config', type=Path)
    checkpoint_command = commands.add_parser('migrate-checkpoints', help='Обновить пути типов в контрольных точках PostgreSQL')
    checkpoint_command.set_defaults(handler=runtime.migrate_checkpoints)
    checkpoint_command.add_argument('config', type=Path)
    status_command = commands.add_parser('runtime-status', help='Состояние рабочего запуска и решения')
    status_command.set_defaults(handler=runtime.serve)
    status_command.add_argument('config', type=Path)
    status_command.add_argument('--decision')
    trade_command = commands.add_parser('sandbox-trade', help='Вход и сверка выбранного счёта Т-Инвестиций в песочнице')
    trade_command.set_defaults(handler=broker.sandbox_trade)
    trade_command.add_argument('action', choices=('start', 'reconcile', 'close'))
    trade_command.add_argument('--account', required=True)
    trade_command.add_argument('--contract', required=True)
    trade_command.add_argument('--company')
    trade_command.add_argument('--approval', type=Path)
    trade_command.add_argument('--publications', type=Path, default=Path('.local/telegram/archive'))
    trade_command.add_argument('--ca-file', type=Path)
    trade_command.add_argument('--allow-independent-stops', action='store_true')
    trade_command.add_argument('--transport', choices=('rest', 'mcp'), default='rest')
    for command in (match_command, events_command, correct_command, reason_command,
                    trades_command, trade_command):
        command.add_argument('--database', type=Path, default=Path('.local/events'))
    return parser


def main() -> int:
    args = build_parser().parse_args()
    database_errors: tuple[type[Exception], ...] = ()
    if args.command not in {'run', 'show', 'replay'}:
        from psycopg import Error
        from sqlalchemy.exc import SQLAlchemyError
        database_errors = (Error, SQLAlchemyError)
    try:
        handler: Callable[[argparse.Namespace], int] = args.handler
        return handler(args)
    except database_errors as error:
        print(f'PostgreSQL: {type(error).__name__}. См. docs/runtime.md.', file=sys.stderr)
        return 1
    except (OSError, ValueError) as error:
        print(f'Ошибка: {error}', file=sys.stderr)
        return 1
