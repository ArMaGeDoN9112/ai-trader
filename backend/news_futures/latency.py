from argparse import Namespace
from bisect import bisect_left, bisect_right
from collections import defaultdict
from datetime import datetime, timedelta
import json
from pathlib import Path
from statistics import median
from typing import Any

from news_futures.config import load_settings
from news_futures.dataflows.publications import TEST_SOURCE
from news_futures.schemas.company import MarketObservation
from news_futures.storage.database import read_archive


class QuoteHistory:
    def __init__(self, observations: list[MarketObservation]):
        self.series: dict[str, list[MarketObservation]] = defaultdict(list)
        for quote in sorted(observations, key=lambda q: (q.received_at, q.market.observed_at)):
            self.series[quote.contract_id].append(quote)
        self.times = {uid: [q.received_at for q in quotes] for uid, quotes in self.series.items()}

    def price(self, uid: str, at: datetime | None) -> float | None:
        if at is None or uid not in self.times:
            return None
        times = self.times[uid]
        oldest = at - timedelta(minutes=1)
        end = bisect_right(times, at)
        fresh = (q for q in self.series[uid][bisect_left(times, oldest):end]
                 if q.market.observed_at >= oldest)
        latest = max(fresh, key=lambda q: q.market.observed_at, default=None)
        return latest.market.last_price if latest else None


def event_delay(root: Path, publication: dict[str, Any], result: dict[str, Any], quotes: QuoteHistory) -> dict[str, Any]:
    revision = result['revision']
    folder = root / 'decisions' / revision
    published = datetime.fromisoformat(publication['published_at'])
    origin = datetime.fromisoformat(publication.get('edited_at') or publication['published_at'])
    received = datetime.fromisoformat(publication['received_at'])
    started = None
    if result.get('processing_started_at'):
        started = datetime.fromisoformat(result['processing_started_at'])
    elif result.get('queue_wait_ms') is not None:
        started = received + timedelta(milliseconds=result['queue_wait_ms'])
    decided = None
    contract = None
    candidates = list((folder / 'candidates').glob('*.json'))
    if len(candidates) > 1:
        candidates = [path for path in candidates
                      if json.loads(path.read_bytes())['proposal_id'] == result.get('proposal', {}).get('id')]
    if candidates:
        candidate = json.loads(candidates[0].read_bytes())
        decided = datetime.fromisoformat(candidate['decided_at'])
        contract = candidate['proposal']['contract_id']
    elif result.get('at') and result['status'] != 'processing':
        decided = datetime.fromisoformat(result['at'])
    selected = folder / 'instrument.json'
    if contract is None and selected.is_file():
        contract = (json.loads(selected.read_bytes()).get('selected') or {}).get('contract_id')
    deltas = {}
    for name, left, right in [('delivery', origin, received), ('queue', received, started),
                              ('processing', started, decided), ('receipt_to_decision', received, decided)]:
        deltas[name] = round((right - left).total_seconds(), 3) if right and left and right >= left else None
    after = decided + timedelta(minutes=5) if decided else None
    prices = [quotes.price(contract, boundary) if contract else None for boundary in (origin, received, decided, after)]
    moves = {name: round((b / a - 1) * 10000, 2) if a and b else None
             for name, a, b in zip(('before_receipt', 'receipt_to_decision', 'next_5m'), prices, prices[1:])}
    return {'revision': revision, 'source': publication['source'], 'status': result['status'], 'reason': result.get('reason'),
            'title': publication['text'][:120], 'published_at': published.isoformat(), 'edition_at': origin.isoformat(),
            'received_at': received.isoformat(), 'started_at': started.isoformat() if started else None,
            'decision_at': decided.isoformat() if decided else None, 'decision_clock': 'candidate' if candidates else 'runtime_result',
            'seconds': deltas, 'contract_id': contract, 'market_bps': moves}


def report(args: Namespace) -> int:
    settings = load_settings(args.config)
    observations = []
    for path in (settings.data_dir / 'decisions').glob('*/market/*.json'):
        observations.append(MarketObservation.model_validate_json(path.read_bytes()))
    if args.quotes:
        with args.quotes.open('rb') as stream:
            observations.extend(MarketObservation.model_validate_json(line) for line in stream)
    quotes = QuoteHistory(observations)
    with read_archive(settings.publications) as db:
        records = db.exec_driver_sql("""
            SELECT publication, result FROM revisions JOIN runtime_decisions USING (revision)
            WHERE publication::json ->> 'source' IS DISTINCT FROM %s ORDER BY runtime_decisions.ordinal
        """, (TEST_SOURCE,)).mappings()
        rows = [event_delay(settings.data_dir, json.loads(row['publication']), json.loads(row['result']), quotes)
                for row in records]
    print(json.dumps(delay_summary(rows), ensure_ascii=False, indent=2))
    return 0


def stage_medians(rows: list[dict[str, Any]]) -> dict[str, Any]:
    stages = {}
    for stage in ('delivery', 'queue', 'processing', 'receipt_to_decision'):
        values = [row['seconds'][stage] for row in rows if row['seconds'][stage] is not None]
        stages[stage] = {'measured': len(values), 'median_seconds': median(values) if values else None}
    return stages


def delay_summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    eligible = [row for row in rows if row['reason'] != 'publication_before_start']
    return {'events': len(rows), 'stages': stage_medians(rows),
            'excluding_before_start': {'events': len(eligible), 'stages': stage_medians(eligible)}, 'rows': rows}
