"""Inventory integrity and failure diagnostics, without cloud credentials."""
import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from tools.check_feature_matrix import ROOT, main, render, unique_object, validate


class FeatureMatrixTests(unittest.TestCase):
    def setUp(self):
        self.data = json.loads((ROOT / 'docs/feature-matrix.json').read_text())

    def assertError(self, fragment):
        errors = validate(self.data)
        self.assertTrue(any(fragment in e for e in errors), errors)

    def test_repository_inventory_and_document_are_current(self):
        self.assertEqual([], validate(self.data))
        self.assertEqual(render(self.data), (ROOT / 'docs/feature-matrix.md').read_text())

    def test_missing_sdk_transport_is_identified(self):
        self.data['rows'].pop()
        self.assertError('go/aws-sns-sqs: missing')

    def test_duplicate_row_is_identified(self):
        self.data['rows'].append(copy.deepcopy(self.data['rows'][0]))
        self.assertError('dotnet/rabbitmq: duplicate')

    def test_missing_and_extra_features_are_rejected(self):
        for name in ('outbox', 'invented'):
            with self.subTest(name=name):
                original = copy.deepcopy(self.data)
                self.data['rows'][0]['features'].pop(name, None)
                if name == 'invented':
                    self.data['rows'][0]['features'][name] = {}
                self.assertError('dotnet/rabbitmq.features')
                self.data = original

    def test_invalid_implementation_has_cell_context(self):
        self.data['rows'][0]['features']['outbox']['implementation'] = 'probably'
        self.assertError('dotnet/rabbitmq/outbox: unknown implementation')

    def test_broken_source_and_test_links_fail(self):
        for field in ('sources', 'tests'):
            with self.subTest(field=field):
                self.data['evidence']['net-outbox'][field] = ['missing-file.cs']
                self.assertError('net-outbox.' + field + ': evidence file does not exist')

    def test_paths_cannot_escape_repository(self):
        for path in ('../README.md', '/etc/passwd'):
            with self.subTest(path=path):
                self.data['evidence']['net-outbox']['sources'] = [path]
                self.assertError('invalid repository path')

    def test_unknown_evidence_is_rejected(self):
        self.data['rows'][0]['features']['outbox']['evidence'] = ['missing']
        self.assertError('dotnet/rabbitmq/outbox: unknown or malformed evidence')

    def test_implemented_claim_requires_test_reference(self):
        self.data['rows'][0]['features']['outbox']['evidence'] = ['outbox-gap']
        self.assertError('implemented capability needs linked test coverage')

    def test_unknown_sdk_cannot_replace_a_required_sdk(self):
        self.data['rows'][0]['sdk'] = 'ruby'
        self.assertError('unknown SDK/transport')
        self.assertError('dotnet/rabbitmq: missing')

    def test_gateway_and_generation_labels_are_not_interchangeable(self):
        self.data['rows'][0]['features']['outbox']['implementation'] = 'gateway'
        self.assertError('gateway is reserved for scheduling')
        self.data['rows'][0]['features']['outbox']['implementation'] = 'shared-tooling'
        self.assertError('shared-tooling is reserved for contract generation')

    def test_cloud_pass_requires_execution_evidence(self):
        self.data['rows'][2]['real_cloud'].update(status='passed', runs=[])   # a row with no recorded run (the .NET AWS row)
        self.assertError('requires scoped successful run evidence')

    def test_cloud_run_requires_date_commit_url_and_feature_scope(self):
        self.data['rows'][1]['real_cloud'] = {'status':'passed','runs':[
            {'url':'dotnet/tests/test.cs','date':'yesterday','commit':'main','features':['everything']} ]}
        for message in ('GitHub Actions run', 'ISO date', 'full tested commit', 'features actually exercised'):
            self.assertError(message)

    def test_successful_cloud_record_is_feature_scoped(self):
        self.data['rows'][1]['real_cloud'] = {'status':'passed','runs':[
            {'url':'https://github.com/example/project/actions/runs/123',
             'date':'2026-12-13','commit':'a'*40,'features':['pubsub']} ]}
        self.assertEqual([], validate(self.data))
        self.assertIn('exercised: pubsub', render(self.data))

    def test_noncloud_and_unrecorded_statuses_cannot_claim_runs(self):
        self.data['rows'][0]['real_cloud']['status'] = 'passed'
        self.assertError('real_cloud.status must be')
        self.data['rows'][2]['real_cloud'].update(status='not-recorded', runs=[{}])
        self.assertError('only passed real-cloud status')

    def test_malformed_shapes_return_diagnostics(self):
        for value in (None, [], 'bad', 42):
            with self.subTest(value=value):
                self.assertTrue(validate(value))
                changed = copy.deepcopy(self.data)
                changed['rows'][0]['features']['outbox'] = value
                self.assertTrue(validate(changed))
                changed['rows'][0]['real_cloud'] = value
                self.assertTrue(validate(changed))

    def test_schema_version_is_strict(self):
        for version in (True, 2, '1'):
            self.data['schema_version'] = version
            self.assertError('schema_version: must be 1')

    def test_duplicate_json_keys_cannot_hide_a_claim(self):
        with self.assertRaisesRegex(ValueError, 'duplicate JSON field'):
            json.loads('{"implementation":"native","implementation":"unsupported"}', object_pairs_hook=unique_object)

    def test_cloud_execution_cannot_verify_an_unsupported_feature(self):
        self.data['rows'][1]['real_cloud'] = {'status':'passed','runs':[
            {'url':'https://github.com/example/project/actions/runs/123',
             'date':'2026-12-13','commit':'a'*40,'features':['replies']} ]}
        self.assertError('cloud run cannot verify replies')

    def test_stale_document_is_rejected_and_can_be_regenerated(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'docs').mkdir()
            doc = root / 'docs/feature-matrix.md'
            doc.write_text('stale')
            # validate retains the real repository root for evidence paths.
            with patch('tools.check_feature_matrix.ROOT', root):
                args = ['--matrix', str(ROOT / 'docs/feature-matrix.json')]
                with patch('sys.stderr'):
                    self.assertEqual(1, main(args))
                with patch('sys.stdout'):
                    self.assertEqual(0, main(args + ['--write-doc']))
                    self.assertEqual(0, main(args))
            self.assertEqual(render(self.data), doc.read_text())

    def test_cli_malformed_json_exits_nonzero_without_traceback(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'matrix.json'
            path.write_text('{')
            result = subprocess.run([sys.executable, str(ROOT / 'tools/check_feature_matrix.py'), '--matrix', str(path)], capture_output=True, text=True)
            self.assertEqual(1, result.returncode)
            self.assertIn(str(path), result.stderr)
            self.assertNotIn('Traceback', result.stderr)

    def test_cli_reports_the_affected_cell(self):
        self.data['rows'][0]['features']['outbox']['implementation'] = 'maybe'
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'matrix.json'
            path.write_text(json.dumps(self.data))
            result = subprocess.run([sys.executable, str(ROOT / 'tools/check_feature_matrix.py'), '--matrix', str(path)], capture_output=True, text=True)
            self.assertEqual(1, result.returncode)
            self.assertIn('dotnet/rabbitmq/outbox', result.stderr)


if __name__ == '__main__':
    unittest.main()
