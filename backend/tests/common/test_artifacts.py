from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from unittest import TestCase
from unittest.mock import patch

from news_futures.common.artifacts import move_artifact, replace_json, write_json


class ArtifactTests(TestCase):
    def test_failed_create_can_be_retried_and_existing_file_is_preserved(self) -> None:
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'decision.json'
            with self.assertRaises(ValueError):
                write_json(path, [1, float('nan')])
            self.assertFalse(path.exists())
            write_json(path, {'value': 1})
            with self.assertRaises(FileExistsError):
                write_json(path, {'value': 2})
            with self.assertRaises(ValueError):
                replace_json(path, float('nan'))
            self.assertEqual(json.loads(path.read_bytes()), {'value': 1})
            self.assertEqual(list(path.parent.iterdir()), [path])

    def test_concurrent_replacements_publish_complete_files(self) -> None:
        ready = Barrier(2)
        sources: list[Path] = []

        def publish(source: Path, target: Path, *, replace: bool) -> None:
            sources.append(source)
            ready.wait(timeout=5)
            move_artifact(source, target, replace=replace)

        with TemporaryDirectory() as directory:
            path = Path(directory) / 'decision.json'
            with patch('news_futures.common.artifacts.move_artifact', side_effect=publish), ThreadPoolExecutor(2) as pool:
                writes = [pool.submit(replace_json, path, value) for value in ('first', 'second')]
                for write in writes:
                    write.result()
            self.assertEqual(len(set(sources)), 2)
            self.assertIn(json.loads(path.read_bytes()), ('first', 'second'))
            self.assertEqual(list(path.parent.iterdir()), [path])
