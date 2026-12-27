"""Verify the internal arithmetic and scope of the archived Q4 observations."""

import hashlib
import json
from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / 'specs/lakehouse/modules/fixtures'


class Q4Evidence(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data = json.loads((FIXTURES / 'q4-consumers.json').read_text())

    def test_source_and_scope(self):
        q = ROOT / 'scripts/perf/tpcds/queries99/query4.sql'
        ref = json.loads((FIXTURES / 'stock-native-inputs-sf10.json').read_text())
        self.assertEqual(self.data['sql_sha256'], hashlib.sha256(q.read_bytes()).hexdigest())
        tables = {'customer', 'date_dim', 'store_sales', 'catalog_sales', 'web_sales'}
        self.assertEqual(set(self.data['input_rows']), tables)
        for table in tables:
            self.assertEqual(self.data['input_rows'][table], ref['rows'][table])
            self.assertEqual(ref['before'][table], ref['after'][table])
        self.assertEqual(self.data['settings']['server_version'], '19.0')

    def test_consumer_counts(self):
        groups = self.data['groups']
        size = sum(n for _, _, n, _, _ in groups)
        self.assertEqual(size, self.data['producer_actual'])
        self.assertEqual(size, 3_264_650)
        by_key = {(c, y): (n, positive) for c, y, n, distinct, positive in groups}
        self.assertEqual(len(groups), len(by_key))
        for _, _, n, distinct, positive in groups:
            self.assertEqual(n, distinct)
            self.assertLessEqual(positive, n)
        total = self.data['producer_plan']
        self.assertEqual(total, 4_756_747)
        single = round(total * .005)
        both = round(total * .005 ** 2)
        positive = round(total * .005 ** 2 / 3)
        for c in 'scw':
            for year, suffix in [(1999, 'firstyear'), (2000, 'secyear')]:
                alias = f't_{c}_{suffix}'
                self.assertEqual(self.data['filters'][f'{c}{year}'],
                                 [total, single, single, both, positive])
                expected = by_key[c, year][int(year == 1999)]
                self.assertEqual(self.data['default'][alias], positive if year == 1999 else both)
                for arm in ['diagnostic', 'analyzed_diagnostic']:
                    self.assertEqual(self.data[arm][alias], [expected, 1])
        self.assertEqual(by_key['s', 1999][1], 308319)
        self.assertEqual(by_key['w', 1999][1], 105004)

    def test_join_controls(self):
        self.assertEqual(self.data['join_methods']['default'], ['Nested Loop'] * 5)
        for arm in ('analyzed_default', 'diagnostic', 'analyzed_diagnostic'):
            self.assertEqual(self.data['join_methods'][arm], ['Hash Join'] * 5)
        pairs, (all_three, vs_store, vs_web, both) = self.data['overlap']
        self.assertEqual(pairs, [['c', 107997], ['s', 190623], ['w', 22730]])
        groups = {(c, y): (n, p) for c, y, n, _, p in self.data['groups']}
        for channel, count in pairs:
            self.assertLessEqual(count, groups[channel, 1999][1])
            self.assertLessEqual(count, groups[channel, 2000][0])
            self.assertLessEqual(all_three, count)
        self.assertLessEqual(vs_store + vs_web - both, all_three)
        self.assertEqual([all_three, vs_store, vs_web], [1870, 908, 898])
        self.assertLessEqual(both, min(vs_store, vs_web))
        self.assertLessEqual(max(vs_store, vs_web), all_three)
        self.assertEqual(self.data['final_rows'], [1, 749, both, both])
        self.assertEqual(both, 637)

    def test_separate_synthetic_controls(self):
        self.assertEqual(len(self.data['synthetic']), 2)
        for i, case in enumerate(self.data['synthetic']):
            plain, off, unguarded = case['replay']
            self.assertEqual(plain, unguarded)
            self.assertEqual(plain[:2], [[128, 36992], [112, 32480]][i])
            self.assertEqual(off[:2], [1, [289, 290][i]])
            self.assertEqual(plain[2:], [[28, 1297381], [13, 1299119]][i])
            self.assertEqual(plain[2:], off[2:])
            indexed, scan = case['lookup']
            self.assertEqual(indexed[:3], ['Index Scan', 8, 25])
            self.assertEqual(scan[:3], ['Seq Scan', 1, 4425])
            self.assertEqual(indexed[3:], [[18, 464614], [17, 481095]][i])
            self.assertEqual(indexed[3:], scan[3:])

    def test_pg19_shadow_extract(self):
        record = json.loads((FIXTURES / 'pg19-scan-shadow.json').read_text())
        raw = json.dumps(record['extract']).encode()
        self.assertEqual(hashlib.sha256(raw).hexdigest(),
                         record['sha256']['probe.json'])
        self.assertEqual(len(record['extract']), 2)
        for i, row in enumerate(record['extract']):
            count = [78910, 78919][i]
            self.assertEqual(row['actual'], count)
            self.assertEqual(row['planned'], count)
            self.assertEqual(row['observation'],
                             f'Upper({count}, Manifest) Exact({i + 2}, Manifest) '
                             'repeat_requests=Absent')
            replay = self.data['synthetic'][i]['replay']
            self.assertEqual(row['requests'], replay[0][2:])
            self.assertEqual(row['requests'], replay[1][2:])
