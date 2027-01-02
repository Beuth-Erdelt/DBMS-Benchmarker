"""
Format numbers of protocol.json and evaluation.json (issue #380): they are written, a newer or invalid one is an error,
a missing one is accepted (protocol) or gives a warning (evaluation), and the docs describe the current formats.

``tests/validations/sqlite_v0.15.0.zip`` is a result folder written by version 0.15.0 (two SQLite databases that
differ in a row), without its pickle files: configs as Python literals, result rows inside protocol.json.

Run from the repository root: python -m unittest tests.test_formats
"""
import contextlib
import io
import json
import os
import re
import shutil
import sys
import tempfile
import unittest
import zipfile
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_benchmark_sqlite import REPO
from test_pipeline_sqlite import CODE, PODS
from test_reading_does_not_write import changed, files_of
from test_result_validations import ZIP
from test_run_cli import options

from dbmsbenchmarker import __version__, benchmarker, formats, inspector, resultsets, tools
from dbmsbenchmarker.exceptions import ResultFormatError
from dbmsbenchmarker.scripts import merge

OLD_ZIP = os.path.join(REPO, 'tests', 'validations', 'sqlite_v0.15.0.zip')
OLD_CODE = '1798886386'
FILES = {'protocol.json': formats.PROTOCOL_FORMAT, 'evaluation.json': formats.EVALUATION_FORMAT}


class FormatTestCase(unittest.TestCase):

    def setUp(self):
        self.results = tempfile.mkdtemp(prefix='dbmsbenchmarker-formats-').replace('\\', '/')
        self.addCleanup(shutil.rmtree, self.results, ignore_errors=True)

    def extract(self, archive, code):
        with zipfile.ZipFile(archive) as file:
            file.extractall(self.results)
        return f'{self.results}/{code}'

    def current(self):
        """A merged and evaluated result folder of this version."""
        folder = self.extract(ZIP, CODE)
        self.quietly(tools.merge_partial_results, self.results + '/', CODE, quiet=True)
        self.evaluate(CODE)
        return folder

    def quietly(self, function, *args, **kwargs):
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            return function(*args, **kwargs)

    def evaluate(self, code):
        evaluate = inspector.inspector(self.results)
        self.quietly(evaluate.load_experiment, code, load=False, store=True)
        return evaluate

    def load(self, code):
        evaluate = inspector.inspector(self.results)
        self.quietly(evaluate.load_experiment, code)
        return evaluate

    def read(self, filename):
        with open(filename) as file:
            return json.load(file)

    def set_format(self, filename, version):
        content = self.read(filename)
        content['format_version'] = version
        with open(filename, 'w') as file:
            json.dump(content, file)


class CurrentFormatTest(FormatTestCase):

    def test_numbers_are_written_and_read(self):
        folder = self.current()
        for name, number in FILES.items():
            self.assertEqual(self.read(f'{folder}/{name}')['format_version'], number)
        self.assertEqual(self.read(folder + '/evaluation.json')['dbmsbenchmarker_version'], __version__)
        with self.assertNoLogs('dbmsbenchmarker', 'WARNING'):
            self.assertEqual(self.load(CODE).get_experiment_list_connections(), PODS)

    def test_copied_protocol_has_a_number(self):
        folder = self.current()
        os.makedirs(folder + '/sub')
        resultsets.copy_protocol(folder, folder + '/sub')
        self.assertEqual(self.read(folder + '/sub/protocol.json')['format_version'], formats.PROTOCOL_FORMAT)


class NewerFormatTest(FormatTestCase):

    def test_loading(self):
        for name, number in FILES.items():
            folder = self.current()
            for version, message in [(number + 1, f'format {number + 1}'), ('x', 'invalid'), (0, 'invalid'), (True, 'invalid')]:
                with self.subTest(name=name, version=version):
                    self.set_format(f'{folder}/{name}', version)
                    with self.assertRaisesRegex(ResultFormatError, f'{name}.* {message}'):
                        self.load(CODE)

    def test_evaluation_can_be_computed_again(self):
        folder = self.current()
        self.set_format(folder + '/evaluation.json', formats.EVALUATION_FORMAT + 1)
        with self.assertRaisesRegex(ResultFormatError, f'read -r .*{os.path.basename(self.results)} -e {CODE}'):
            self.load(CODE)
        self.quietly(benchmarker.run_cli, options(mode='read', result_folder=folder, generate_evaluation='basic'))
        self.assertEqual(self.load(CODE).get_experiment_list_connections(), PODS)

    def test_run_and_continue_change_nothing(self):
        folder = self.current()
        self.set_format(folder + '/protocol.json', formats.PROTOCOL_FORMAT + 1)
        config = self.results + '/config'
        os.makedirs(config)
        for name in ['connections.config', 'queries.config']:
            shutil.copy(f'{folder}/{name}', config)
        with open(config + '/connections.config', 'a') as file:
            file.write(' ')
        before = files_of(folder)
        for mode in ['run', 'continue']:
            with self.subTest(mode=mode), mock.patch.object(benchmarker, 'run_mode') as run:
                with self.assertRaises(ResultFormatError):
                    self.quietly(benchmarker.run_cli, options(mode=mode, result_folder=folder, config_folder=config))
                run.assert_not_called()
                self.assertEqual(changed(before, files_of(folder)), [])

    def test_merge_changes_nothing(self):
        folder = self.extract(ZIP, CODE)
        self.set_format(f'{folder}/{PODS[1]}/protocol.json', formats.PROTOCOL_FORMAT + 1)
        before = files_of(folder)
        error = io.StringIO()
        with self.assertRaises(SystemExit) as stopped, contextlib.redirect_stderr(error):
            merge.merge(['-r', self.results + '/', '-c', CODE])
        self.assertRegex(str(stopped.exception.code), f'^Error: .*{PODS[1]}.* format {formats.PROTOCOL_FORMAT + 1}')
        self.assertEqual(changed(before, files_of(folder)), [])


class WithoutNumberTest(FormatTestCase):

    def test_folder_of_version_0_15(self):
        folder = self.extract(OLD_ZIP, OLD_CODE)
        for name in FILES:
            self.assertNotIn('format_version', self.read(f'{folder}/{name}'))
        before = files_of(folder)
        with self.assertLogs('dbmsbenchmarker', 'WARNING') as logs:
            stored = self.load(OLD_CODE)
        self.assertEqual(len(logs.output), 1, logs.output)
        self.assertRegex(logs.output[0], 'evaluation.json has no format_version.*evaluate again')
        self.assertEqual(changed(before, files_of(folder)), [])
        self.check(stored)
        # the evaluation of this version has the same times, and a number
        mean = stored.get_aggregated_query_statistics(type='timer', name='execution', query_aggregate='Mean')
        self.evaluate(OLD_CODE)
        with self.assertNoLogs('dbmsbenchmarker', 'WARNING'):
            computed = self.load(OLD_CODE)
        self.check(computed)
        again = computed.get_aggregated_query_statistics(type='timer', name='execution', query_aggregate='Mean')
        self.assertEqual(mean.round(6).to_dict(), again.round(6).to_dict())

    def check(self, evaluate):
        self.assertEqual(evaluate.get_experiment_list_connections(), ['SQLite-A', 'SQLite-B'])
        self.assertEqual(evaluate.get_experiment_list_queries(), [1, 2, 3])
        self.assertIn('differing result set', evaluate.get_warning(1)['SQLite-B'])
        self.assertIn('missing_table', evaluate.get_error(3)['SQLite-A'])
        # rows that are inside protocol.json
        self.assertEqual(evaluate.benchmarks.protocol['query']['1']['dataStorage'], [[['ID', 'V'], [1.0, 'x'], [2.0, 'y']]])
        self.assertEqual(evaluate.benchmarks.protocol['query']['1']['resultSets']['SQLite-B'][0][2], [2.0, 'z'])

    def test_merge_of_different_formats(self):
        """Partial results without and with a number give a protocol with the current one."""
        folder = self.extract(ZIP, CODE)
        self.assertNotIn('format_version', self.read(f'{folder}/{PODS[0]}/protocol.json'))
        self.set_format(f'{folder}/{PODS[1]}/protocol.json', formats.PROTOCOL_FORMAT)
        self.assertEqual(self.quietly(tools.merge_partial_results, self.results + '/', CODE, quiet=True), [])
        protocol = self.read(folder + '/protocol.json')
        self.assertEqual(protocol['format_version'], formats.PROTOCOL_FORMAT)
        self.assertEqual(sorted(protocol['total']), PODS)


class DocsTest(FormatTestCase):

    def page(self, name):
        with open(os.path.join(REPO, 'docs', name), encoding='utf-8') as file:
            return file.read()

    def test_docs_describe_the_current_formats(self):
        folder = self.current()
        for file, page, number, parts in [
            ('protocol.json', 'Format-Protocol', formats.PROTOCOL_FORMAT, ['query', 'total']),
            ('evaluation.json', 'Format-Evaluation', formats.EVALUATION_FORMAT, ['dbms', 'query']),
        ]:
            text = self.page(f'{page}-{number}.md')
            self.assertEqual(re.findall(r'"format_version": (\d+)', text), [str(number)])
            content = self.read(f'{folder}/{file}')
            fields = set(content) | set(content.get('general', {}))
            for part in parts:
                for section in content[part].values():
                    fields |= set(section)
            self.assertEqual([field for field in sorted(fields) if f'`{field}`' not in text], [], page)


if __name__ == '__main__':
    unittest.main()
