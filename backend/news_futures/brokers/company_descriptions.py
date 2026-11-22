import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep

import httpx

from news_futures.brokers.tbank import SANDBOX_REST
from news_futures.common.artifacts import move_artifact, write_json
from news_futures.dataflows.catalog import COMPANY_DESCRIPTION_LIMIT, catalog_rows


def refresh_company_descriptions(client: httpx.Client, path: Path, tickers: set[str]) -> dict[str, int]:
    original = path.read_bytes()
    rows = catalog_rows(original)
    unknown = tickers - {row.ticker for row in rows}
    if unknown:
        raise ValueError(f'Неизвестные тикеры: {", ".join(sorted(unknown))}')
    assets = sorted({row.company_id for row in rows if not tickers or row.ticker in tickers})
    descriptions: dict[str, str] = {}
    next_request = monotonic()
    for uid in assets:
        sleep(max(0, next_request - monotonic()))
        next_request = monotonic() + 0.5
        response = client.post(f'{SANDBOX_REST}InstrumentsService/GetAssetBy', json={'id': uid})
        response.raise_for_status()
        asset = response.json()['asset']
        if not isinstance(asset, dict) or asset.get('uid') != uid:
            raise ValueError('invalid_asset_identity')
        description = asset.get('description', '')
        if not isinstance(description, str):
            raise ValueError('invalid_asset_description')
        description = ' '.join(description.split())
        if len(description) > COMPANY_DESCRIPTION_LIMIT:
            description = description[:COMPANY_DESCRIPTION_LIMIT - 1].rstrip() + '…'
        descriptions[uid] = description

    report = json.loads(original)
    for row in report['operations']['catalog']['data']:
        if row['company_id'] in descriptions:
            description = descriptions[row['company_id']]
            if description:
                row['description'] = description
            else:
                row.pop('description', None)
    with TemporaryDirectory(dir=path.parent) as temporary:
        updated = Path(temporary) / path.name
        write_json(updated, report)
        if path.read_bytes() != original:
            raise ValueError('Каталог изменился во время загрузки описаний. Повтори команду.')
        move_artifact(updated, path, replace=True)
    return {'assets': len(assets), 'described': sum(bool(description) for description in descriptions.values())}
