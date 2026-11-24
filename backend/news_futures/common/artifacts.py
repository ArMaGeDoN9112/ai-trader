"""Atomic writes for local JSON artifacts."""

import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from time import monotonic, sleep


def write_json(path: Path, value: object) -> None:
    _publish_json(path, value, replace=False)


def replace_json(path: Path, value: object) -> None:
    _publish_json(path, value, replace=True)


def _publish_json(path: Path, value: object, *, replace: bool) -> None:
    with TemporaryDirectory(dir=path.parent) as staging:
        temporary = Path(staging) / path.name
        with temporary.open('w', encoding='utf-8') as output:
            json.dump(value, output, ensure_ascii=False, indent=2, allow_nan=False)
            output.write('\n')
        if replace:
            move_artifact(temporary, path, replace=True)
        elif sys.platform == 'win32':
            move_artifact(temporary, path)
        else:
            path.hardlink_to(temporary)


WINDOWS_RENAME_RETRY_ERRORS = (5, 32, 33)
RENAME_RETRY_TIMEOUT = 0.5
RENAME_RETRY_INTERVAL = 0.01


def move_artifact(source: Path, target: Path, *, replace: bool = False) -> None:
    move = source.replace if replace else source.rename
    deadline = monotonic() + RENAME_RETRY_TIMEOUT
    while True:
        try:
            move(target)
            return
        except PermissionError as error:
            # A Windows reader can briefly deny renaming an open artifact or its directory.
            if sys.platform != 'win32' or error.winerror not in WINDOWS_RENAME_RETRY_ERRORS or monotonic() >= deadline:
                raise
            sleep(RENAME_RETRY_INTERVAL)
