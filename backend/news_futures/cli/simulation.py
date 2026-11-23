from argparse import Namespace
import json
from pathlib import Path
from uuid import uuid4

from news_futures.simulation import run as run_simulation


def replay(args: Namespace) -> int:
    from datetime import timedelta
    from news_futures.replay import replay
    from news_futures.schemas.company import MarketObservation

    if not args.decisions.is_dir():
        raise ValueError('Каталог решений не найден.')
    with args.quotes.open('rb') as source:
        report = replay(args.decisions, (MarketObservation.model_validate_json(line) for line in source),
                        max_outcome_lag=timedelta(seconds=args.max_outcome_lag_seconds))
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0


def run(args: Namespace) -> int:
    directory = args.directory or Path('.local/news-futures') / str(uuid4())
    trace = run_simulation(directory)
    result = {
        'mode': 'simulation', 'status': trace['execution']['status'],
        'directory': str(directory.resolve()),
        'trace_file': str((directory / 'trace.json').resolve()),
    }
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


def show(args: Namespace) -> int:
    result = json.loads((args.directory / 'trace.json').read_text(encoding='utf-8'))
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


def benchmark(args: Namespace) -> int:
    from news_futures.benchmark import run
    return run(args)


def latency(args: Namespace) -> int:
    from news_futures.latency import report
    return report(args)
