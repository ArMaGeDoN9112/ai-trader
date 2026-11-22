from argparse import Namespace
import json
import sys

from news_futures.common.errors import CredentialsError


def migrate_sqlite(args: Namespace) -> int:
    from news_futures.storage.migrate import migrate
    from news_futures.config import load_settings
    print(json.dumps(migrate(load_settings(args.config).data_dir)))
    return 0


def migrate_checkpoints(args: Namespace) -> int:
    from news_futures.storage.migrate import migrate_checkpoints
    from news_futures.config import load_settings
    print(json.dumps(migrate_checkpoints(load_settings(args.config).data_dir)))
    return 0


def operator_api(args: Namespace) -> int:
    if not 0 <= args.port <= 65535:
        args.parser.error('Укажите порт от 0 до 65535.')
    from news_futures.api.server import serve_operator
    try:
        return serve_operator(args.config, args.port, args.bind, frontend=args.frontend)
    except ImportError:
        print('Установите зависимости по docs/runtime.md.', file=sys.stderr)
        return 1


def serve(args: Namespace) -> int:
    try:
        from news_futures.startup import run_runtime
        from news_futures.common.errors import RuntimeErrorInfo
        from news_futures.storage.runtime_report import runtime_report
    except ImportError:
        print('Установите зависимости по docs/runtime.md.', file=sys.stderr)
        return 1
    try:
        if args.command == 'runtime-status':
            print(json.dumps(runtime_report(args.config, args.decision), ensure_ascii=False, indent=2))
            return 0
        import asyncio
        return asyncio.run(run_runtime(args.config, args.once))
    except KeyboardInterrupt:
        return 130
    except (RuntimeErrorInfo, CredentialsError) as error:
        print(f'{error} См. docs/runtime.md.', file=sys.stderr)
        return 1
    except Exception as error:
        print(f'Рабочий цикл: {type(error).__name__}. Проверьте подключение и docs/runtime.md.',
              file=sys.stderr)
        return 1
