"""Offline checks of full launch pricing for serial comparisons."""
import unittest

import aws_cost as cost

SECOND = 10**9


def block(ns, get=0, head=0, listing=0):
    return dict(q=1, arm='test', phase='timed', elapsed_ns=ns,
                get=get, head=head, list=listing, status='ok')


class BillingTests(unittest.TestCase):
    def test_minimum_once_per_start_includes_idle_and_failed_queries(self):
        rows = [block(SECOND), dict(block(2*SECOND), status="timeout")]
        for elapsed, billed in [(4*SECOND, 60), (60*SECOND, 60), (60*SECOND+1, 61),
                                (71*SECOND, 71), (3600*SECOND, 3600)]:
            with self.subTest(ns=elapsed):
                report = cost.estimate(elapsed, rows)
                self.assertEqual(report['billed_seconds'], billed)
                self.assertEqual(report['unallocated_ns'], elapsed-3*SECOND)
                for market, rate in [('spot', .464), ('on_demand', 1.33056)]:
                    price = report[market]
                    self.assertAlmostEqual(price['compute_usd'], rate*billed/3600)
                    total = sum(r[market+'_usd'] for r in report['blocks'])
                    self.assertAlmostEqual(total+price['unallocated_usd'], price['subtotal_usd'])
                self.assertEqual(report['blocks'][1]['status'], 'timeout')

    def test_local_nvme_is_bundled_and_ebs_only_needs_two_volumes(self):
        args = (3600*SECOND, [block(SECOND)])
        local = cost.estimate(*args)
        self.assertEqual(local['profile']['instance'], 'r8id.4xlarge')
        self.assertEqual(local['profile']['cache_gib'], 32)
        self.assertEqual(local['profile']['os_gib'], 32)
        self.assertEqual(local['cache_volume_usd'], 0)
        self.assertAlmostEqual(local['os_volume_usd'], .08*32/720)
        remote = cost.estimate(*args, profile=cost.EBS_ONLY)
        self.assertAlmostEqual(remote['gp3_usd'], .08*64/720)
        self.assertAlmostEqual(remote['cache_volume_usd'], .08*32/720)
        with self.assertRaises(ValueError):
            cost.estimate(*args, profile=dict(cost.EBS_ONLY, cache_medium='instance_nvme'))
        with self.assertRaises(ValueError):
            cost.estimate(*args, profile=dict(cost.DEFAULT, cache_gib=900))

    def test_operation_classes_and_storage(self):
        report = cost.estimate(3600*SECOND, [block(SECOND, 1000, 1000, 1000)])
        self.assertAlmostEqual(report['s3_requests_usd'], .0058)
        self.assertAlmostEqual(report['gp3_usd'], .08*32/720)
        self.assertAlmostEqual(report['spot']['subtotal_usd'], .464+.0058+.08*32/720)
        self.assertEqual(report['blocks'][0]['list_usd'], .005)
        self.assertEqual(report['gateway_and_transfer_usd'], 0)

    def test_missing_list_and_unmetered_requests_are_not_free(self):
        report = cost.estimate(SECOND, [block(1, 3, 1, None), block(1, None, None, 9)])
        self.assertEqual(report['missing_request_counts'], ['get', 'head', 'list'])
        self.assertIsNone(report['blocks'][0]['list_usd'])
        self.assertAlmostEqual(report['s3_requests_usd'], 4*.0000004+9*.000005)

    def test_invalid_shape_rates_counts_or_overlapping_time(self):
        for row in [block(0), block(SECOND+1), block(10, True), block(10, -1)]:
            with self.assertRaises(ValueError):
                cost.estimate(SECOND, [row])
        for field, value in [('spot_usd_hour', float('nan')), ('vcpu', True),
                             ('memory_gib', 0), ('region', 'us-west-2')]:
            with self.assertRaises(ValueError):
                cost.estimate(SECOND, [], profile=dict(cost.DEFAULT, **{field: value}))

    def test_other_running_time_and_storage(self):
        report = cost.estimate(SECOND, [block(SECOND)], extra_seconds=90, stored_gib=32)
        self.assertEqual(report['billed_seconds'], 91)
        self.assertAlmostEqual(report['s3_storage_usd'], 32*.023*91/(720*3600))
        self.assertIsNone(cost.estimate(SECOND, [])['s3_storage_usd'])

    def test_rollup_and_reference_shape(self):
        with self.assertRaises(ValueError):
            cost.validate(dict(cost.DEFAULT, memory_gib=64))
        report = cost.estimate(SECOND, [block(1, 3, 1, None), block(1, 4, 0, 9)])
        self.assertEqual(report['observed_attempts'], dict(get=7, head=1, list=9))
        self.assertEqual(report['missing_request_counts'], ['list'])
        self.assertIsNone(cost.estimate(SECOND, [block(1, listing=None)])['observed_attempts']['list'])

    def test_start_to_finish_clock_and_shape_declaration(self):
        import argparse
        from unittest.mock import patch
        parser = argparse.ArgumentParser()
        cost.add_options(parser)
        with self.assertRaises(ValueError):
            cost.RunCost(parser.parse_args(['--rig-shape', '5:16']))
        with patch('aws_cost.time.monotonic_ns', side_effect=[0, 5*SECOND, 72*SECOND]):
            run = cost.RunCost(parser.parse_args(['--rig-shape', '16:128']))
            run.record(SECOND, 1, 'duck4', 'direct', 'TIMEOUT: message')
            with self.assertRaises(ValueError):
                run.record(SECOND, 1, 'duck4', 'direct', 'ok')
            receipt = run.finish()
        self.assertEqual(receipt['billed_seconds'], 72)
        self.assertEqual(receipt['shape_basis'], 'declared')
        self.assertEqual(receipt['unallocated_ns'], 68*SECOND)
        self.assertEqual(receipt['blocks'][0]['status'], 'TIMEOUT')


class HarnessTests(unittest.TestCase):
    def test_duckdb_direct_and_counted_are_separate_on_one_launch(self):
        import json
        from pathlib import Path
        import tempfile
        from unittest.mock import Mock, patch
        import duckdb_tpcds as runner

        conn = Mock()
        conn.execute.return_value.fetchall.side_effect = [[], [(None, {})]]
        proxy = Mock()
        proxy.since.side_effect = [[dict(method='HEAD', path='/bind', bytes=0)], [
            dict(method='HEAD', path='/table', bytes=0),
            dict(method='GET', path='/table?list-type=2', bytes=0)], []]
        with tempfile.TemporaryDirectory() as tmp:
            argv = ['duckdb_tpcds', '--cohort', 'local', '--catalog', 'fixture',
                    '--out', tmp, '--samples', '1', '--threads', '1', '--rig-shape', '16:128',
                    '--pg-dsn', 'fixture', '--proxy-port', '0']
            modules = {'duckdb': Mock(__version__='fixture'), 'psycopg2': Mock()}
            with (patch.dict('sys.modules', modules), patch('sys.argv', argv),
                  patch.dict('os.environ', S3_ACCESS_KEY_ID='synthetic', S3_SECRET_ACCESS_KEY='synthetic'),
                  patch.object(runner, 'query_texts', return_value={1: 'SELECT 42'}),
                  patch.object(runner, 'catalog_tables', return_value=[]),
                  patch.object(runner, 'snapshots', return_value={}),
                  patch.object(runner, 'start_proxy', return_value=Mock(server_port=15670)),
                  patch.object(runner, 'ProxyLog', return_value=proxy),
                  patch.object(runner, 'connect', return_value=conn) as connect,
                  patch.object(runner, 'run_query', return_value=(.01, [(42,)])),
                  patch('time.sleep')):
                self.assertEqual(runner.main(), 0)
            data = json.loads((Path(tmp)/'sweep-receipt-local-duckdb.json').read_text())
            modules['psycopg2'].connect.return_value.close.assert_called_once()
            bill = data['receipt']['aws_cost']
            self.assertEqual(bill['billed_seconds'], 60)
            self.assertEqual(connect.call_args.kwargs['port'], 15670)
            binding, direct, setup, counted, close = bill['blocks']
            self.assertEqual((binding['phase'], binding['get']), ('direct_setup', None))
            self.assertEqual((setup['phase'], setup['head']), ('proxy_setup', 1))
            self.assertEqual(bill['observed_attempts']['head'], 2)
            self.assertEqual((direct['phase'], direct['get']), ('direct', None))
            self.assertEqual((counted['phase'], counted['head'], counted['list']), ('proxy', 1, 1))
            self.assertAlmostEqual(bill['s3_requests_usd'], .0000058)

    def test_declared_capacity_selects_a_matching_shape(self):
        import argparse
        parser = argparse.ArgumentParser()
        cost.add_options(parser)
        for shape, sku, rate in [('4:16', 'm8id.xlarge', .0976), ('4:32', 'r8id.xlarge', .1153),
                                 ('8:32', 'm8id.2xlarge', .1997), ('8:64', 'r8id.2xlarge', .2913)]:
            profile = cost.RunCost(parser.parse_args(['--rig-shape', shape])).profile
            self.assertEqual((profile['instance'], profile['spot_usd_hour']), (sku, rate))

    def test_postgres_logical_reads_are_priced_without_claiming_wire_coverage(self):
        import argparse
        from tpcds_sweep import record_cost
        parser = argparse.ArgumentParser()
        cost.add_options(parser)
        clock = cost.RunCost(parser.parse_args([]))
        origin = dict(whole_gets=1, range_gets=2, stream_gets=3, head_gets=1)
        record_cost(clock, clock.start, 1, 'pg', 'pair', dict(status='ok', cost_origin=origin))
        report = clock.finish()
        self.assertIsNone(report['observed_attempts']['get'])
        self.assertEqual(report['logical_operations']['get'], 6)
        self.assertEqual(report['observed_attempts_usd'], 0)
        self.assertAlmostEqual(report['logical_operations_usd'], 7*.0000004)
        self.assertAlmostEqual(report['s3_requests_usd'], 7*.0000004)
        self.assertEqual(report['missing_request_counts'], ['get', 'head', 'list'])

    def test_scope_and_counts_in_list_pass(self):
        import argparse
        from tpcds_sweep import record_cost, scoped_requests
        parser = argparse.ArgumentParser()
        cost.add_options(parser)
        clock = cost.RunCost(parser.parse_args([]))
        event = dict(intervals_complete=False, parallel_workers_included=False,
                     operations={k: {'ok': n} for k, n in
                                 [('head', 3), ('whole_get', 5), ('range_get', 3), ('list', 0)]})
        rec = dict(status='ok', scoped_requests=scoped_requests({'storage': {'scoped_s3': event}}))
        record_cost(clock, clock.start, 1, 'pg', 'list', rec)
        report = clock.finish()
        self.assertEqual(report['observed_attempts'], dict(get=8, head=3, list=0))
        self.assertEqual(report['missing_request_counts'], ['get', 'head', 'list'])
        self.assertIs(report['blocks'][0]['intervals_complete'], False)
        self.assertIs(report['blocks'][0]['parallel_workers_included'], False)

    def test_proxy_accounts_at_admission_even_if_the_previous_request_finishes_late(self):
        from duckdb_tpcds import ProxyLog, summarize_requests
        log = ProxyLog()
        first = log.begin('HEAD', '/fixture', None)
        mark = log.mark()
        log.begin('GET', '/fixture', 'bytes=0-10')
        log.finish(first, 200, 0, .1)
        self.assertEqual(summarize_requests(log.since(0))['head'], 1)
        self.assertEqual(summarize_requests(log.since(mark))['head'], 0)
        self.assertEqual(summarize_requests(log.since(mark))['range_get'], 1)

    def test_classify_complete_url_by_parameter_not_key_substring(self):
        from duckdb_tpcds import ProxyLog, summarize_requests
        log = ProxyLog()
        log.begin('GET', '/fixture/marker=123/file.parquet', None)
        log.begin('GET', '/fixture/file?x=continuation-token', None)
        self.assertEqual(summarize_requests(log.since(0))['whole_get'], 2)
        mark = log.mark()
        log.begin('GET', '/fixture?prefix=' + 'x'*501 + '&list-type=2', None)
        self.assertEqual(summarize_requests(log.since(mark))['list'], 1)

    def test_no_blocks_has_no_api_coverage(self):
        report = cost.estimate(SECOND, [])
        self.assertEqual(report["missing_request_counts"], ["get", "head", "list"])
