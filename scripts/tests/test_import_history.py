import gzip
import hashlib
import io
import json
from pathlib import Path
import sys
import tarfile
import tempfile
import unittest
from unittest import mock

import import_history

T = 1794268800.0


def trace(icao='ABC123', points=()):
    return {'icao': icao, 'timestamp': T, 'trace': list(points)}


class ConvertTest(unittest.TestCase):
    def test_converts_units_to_si_and_marks_the_ground(self):
        [air, ground] = import_history.convert(trace(points=[
            [0, 40.0, -3.0, 10000, 450, 90.5, 0, -1000, {'flight': 'IBE123  '}],
            [12, 40.1, -3.0, 'ground', 10, 90, 0, None, None],
        ]), 10)
        self.assertEqual('abc123', air['icao'])
        self.assertEqual('IBE123', air['callsign'])
        self.assertEqual(3048.0, air['altitudeM'])
        self.assertEqual(231.4998, air['velocityMps'])
        self.assertEqual(-5.08, air['verticalRateMps'])
        self.assertFalse(air['onGround'])
        self.assertEqual(round(T * 1000), air['eventTime'])
        self.assertTrue(ground['onGround'])
        self.assertIsNone(ground['altitudeM'])
        self.assertEqual('IBE123', ground['callsign'])

    def test_keeps_the_first_point_of_each_interval_inside_the_area(self):
        events = import_history.convert(trace(points=[
            [0, 40.0, -3.0, 1000, 200, 0, 0, 0, {}],
            [5, 40.0, -3.0, 1000, 200, 0, 0, 0, {}],
            [11, 50.0, -3.0, 1000, 200, 0, 0, 0, {}],
            [15, 40.0, -3.0, 1000, 200, 0, 0, 0, {}],
            [21, 40.0, 6.0, 1000, 200, 0, 0, 0, {}],
            [25, None, -3.0, 1000, 200, 0, 0, 0, {}],
        ]), 10)
        self.assertEqual([round(T * 1000), round((T + 15) * 1000)], [e['eventTime'] for e in events])

    def test_squawk_expires_after_sixty_seconds(self):
        events = import_history.convert(trace(points=[
            [0, 40.0, -3.0, 1000, 200, 0, 0, 0, {'squawk': '7700'}],
            [50, 40.0, -3.0, 1000, 200, 0, 0, 0, {}],
            [70, 40.0, -3.0, 1000, 200, 0, 0, 0, {}],
        ]), 10)
        self.assertEqual(['7700', '7700', None], [e['squawk'] for e in events])

    def test_ignores_invalid_icao_and_non_numeric_values(self):
        self.assertEqual([], import_history.convert(trace('xyz', [[0, 40, -3, 1000, 1, 1, 0, 0, {}]]), 10))
        [event] = import_history.convert(trace(points=[[0, 40, -3, 'x', float('nan'), 1, 0, 0, {}]]), 10)
        self.assertIsNone(event['altitudeM'])
        self.assertIsNone(event['velocityMps'])


class MainTest(unittest.TestCase):
    def test_reads_a_tar_split_in_parts_and_writes_a_sorted_replay_with_its_manifest(self):
        with tempfile.TemporaryDirectory() as directory:
            directory = Path(directory)
            archive = io.BytesIO()
            with tarfile.open(fileobj=archive, mode='w') as tar:
                for name, document in [
                    ('traces/23/trace_full_def456.json', trace('def456', [[3, 41, 2, 500, 150, 0, 0, 0, {}]])),
                    ('traces/23/trace_full_abc123.json', trace('abc123', [[3, 40, -3, 500, 150, 0, 0, 0, {}],
                                                                          [20, 40, -3, 600, 150, 0, 0, 0, {}]])),
                    ('traces/23/other.json', trace('aaaaaa', [[0, 40, -3, 500, 150, 0, 0, 0, {}]])),
                ]:
                    raw = gzip.compress(json.dumps(document).encode())
                    info = tarfile.TarInfo(name)
                    info.size = len(raw)
                    tar.addfile(info, io.BytesIO(raw))
            data = archive.getvalue()
            parts = [directory / 'part.aa', directory / 'part.ab']
            parts[0].write_bytes(data[:700])
            parts[1].write_bytes(data[700:])
            output = directory / 'out' / 'day.jsonl.gz'
            argv = ['import_history.py', *map(str, parts), '--output', str(output)]
            with mock.patch.object(sys, 'argv', argv), mock.patch('builtins.print'):
                import_history.main()
            rows = [json.loads(line) for line in gzip.decompress(output.read_bytes()).splitlines()]
            self.assertEqual(['abc123', 'def456', 'abc123'], [row['icao'] for row in rows])
            manifest = json.loads(output.with_suffix('.manifest.json').read_text())
            self.assertEqual(3, manifest['rows'])
            self.assertEqual(2, manifest['aircraft'])
            self.assertEqual(2, manifest['source_trace_files'])
            self.assertEqual(hashlib.sha256(output.read_bytes()).hexdigest(), manifest['sha256'])


if __name__ == '__main__':
    unittest.main()
