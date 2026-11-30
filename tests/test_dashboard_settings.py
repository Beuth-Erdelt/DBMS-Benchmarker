"""
Network settings of the dashboard (issue #288): it listens on 127.0.0.1 unless --host
says otherwise, refuses --debug on other interfaces, and warns when it is reachable
from other machines without user and password.

Run from the repository root: python -m unittest discover tests
"""
import contextlib
import io
import sys
import unittest
from unittest import mock

from dbmsbenchmarker.scripts import dashboardcli


class CheckServerSettingsTest(unittest.TestCase):

    def test_loopback(self):
        for host in ['127.0.0.1', 'localhost', '::1', '127.0.0.2']:
            with self.subTest(host=host):
                self.assertTrue(dashboardcli.is_loopback(host))
        for host in ['0.0.0.0', '192.168.0.1', '::', 'dashboard.example.org']:
            with self.subTest(host=host):
                self.assertFalse(dashboardcli.is_loopback(host))

    def test_loopback_allows_everything(self):
        self.assertEqual(dashboardcli.check_server_settings('127.0.0.1', True, False), (None, None))

    def test_debug_refused_on_other_interfaces(self):
        error, warning = dashboardcli.check_server_settings('0.0.0.0', True, True)
        self.assertIn('--debug', error)
        self.assertIsNone(warning)

    def test_warning_without_auth(self):
        error, warning = dashboardcli.check_server_settings('0.0.0.0', False, False)
        self.assertIsNone(error)
        self.assertIn('without user and password', warning)

    def test_no_warning_with_auth(self):
        self.assertEqual(dashboardcli.check_server_settings('0.0.0.0', False, True), (None, None))


class StartupTest(unittest.TestCase):
    """startup() with the inspector, the layout and the server replaced by mocks."""

    def start(self, *argv):
        stdout = io.StringIO()
        with mock.patch.object(sys, 'argv', ['dbmsdashboard', '-r', '.', *argv]), \
                mock.patch.object(dashboardcli, 'inspector'), \
                mock.patch.object(dashboardcli, 'layout'), \
                mock.patch.object(dashboardcli.app, 'run') as run, \
                contextlib.redirect_stdout(stdout):
            dashboardcli.startup()
        return run, stdout.getvalue()

    def test_default_host_is_loopback(self):
        run, output = self.start()
        self.assertEqual(run.call_args.kwargs['host'], '127.0.0.1')
        self.assertNotIn('Warning', output)

    def test_host_is_passed(self):
        run, output = self.start('--host', '0.0.0.0')
        self.assertEqual(run.call_args.kwargs['host'], '0.0.0.0')
        self.assertIn('without user and password', output)

    def test_debug_on_all_interfaces_exits(self):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as raised:
            self.start('--host', '0.0.0.0', '-d')
        self.assertEqual(raised.exception.code, 2)


if __name__ == '__main__':
    unittest.main()
