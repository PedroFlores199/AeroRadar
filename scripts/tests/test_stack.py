import gzip
import json
from pathlib import Path
import tempfile
import unittest

import stack


class StackTest(unittest.TestCase):
    def test_rates_give_the_mean_and_the_fastest_interval(self):
        self.assertEqual((150.0, 200.0), stack.rates([(0, 1000), (5, 1500), (10, 2500)]))
        self.assertEqual((0.0, 0.0), stack.rates([(0, 1000)]))

    def test_reads_the_summary_that_the_producer_prints_at_the_end(self):
        logs = 'arrancando\n{"events":3,"firstEvent":1,"lastEvent":9,"seconds":0.5}\nReplay finalizado.\n'
        self.assertEqual(3, stack.producer_result(logs)['events'])
        self.assertIsNone(stack.producer_result('sin resumen\n'))

    def test_replay_slice_applies_start_and_limit_like_the_producer(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'day.jsonl.gz'
            rows = [('aaaaaa', 1), ('bbbbbb', 5), ('aaaaaa', 6), ('cccccc', 8), ('dddddd', 9)]
            with gzip.open(path, 'wt', encoding='utf-8') as output:
                for icao, time in rows:
                    output.write(json.dumps({'icao': icao, 'eventTime': time}) + '\n')
            self.assertEqual({'events': 3, 'aircraft': 3, 'first_event': 5, 'last_event': 8},
                             stack.replay_slice(5, 3, path))
            self.assertEqual(5, stack.replay_slice(path=path)['events'])

    def test_low_airports_use_the_catalog_elevation(self):
        low = stack.low_airports()
        self.assertIn('BCN', low)
        self.assertIn('AGP', low)
        self.assertNotIn('MAD', low)


if __name__ == '__main__':
    unittest.main()
