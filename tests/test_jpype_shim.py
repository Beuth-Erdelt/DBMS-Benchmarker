"""
The JPype thread-attach shim in dbmsbenchmarker/tools.py: jaydebeapi.connect() calls
jpype.isThreadAttachedToJVM() and jpype.attachThreadToJVM(), which JPype deprecates. The shim
routes both to java.lang.Thread.isAttached() / attach(), so connecting emits no deprecation
warning and keeps working once JPype removes the old functions. No Java needed.

Run from the repository root: python -m unittest tests.test_jpype_shim
"""
import inspect
import sys
import types
import unittest
import warnings
from unittest import mock

import jaydebeapi

from dbmsbenchmarker import tools


def _deprecated(name):
    def func():
        warnings.warn('jpype.%s is deprecated' % name, DeprecationWarning, stacklevel=2)
        func.calls += 1
        return False
    func.calls = 0
    return func


def _fake_jpype(thread):
    """A jpype module with deprecated thread functions; JClass returns the given Thread class."""
    fake = types.ModuleType('jpype')
    fake.isThreadAttachedToJVM = _deprecated('isThreadAttachedToJVM')
    fake.attachThreadToJVM = _deprecated('attachThreadToJVM')
    fake.JClass = lambda name: thread
    return fake


class NewThread:
    attached = False

    @classmethod
    def isAttached(cls):
        return cls.attached

    @classmethod
    def attach(cls):
        cls.attached = True


class OldThread:
    pass


class JPypeShimTest(unittest.TestCase):

    def setUp(self):
        NewThread.attached = False

    def _shim(self, thread):
        fake = _fake_jpype(thread)
        originals = (fake.isThreadAttachedToJVM, fake.attachThreadToJVM)
        with mock.patch.dict(sys.modules, {'jpype': fake}):
            tools._shim_jpype_thread_attach()
        return fake, originals

    def test_new_api_used_without_warning(self):
        fake, (old_is_attached, old_attach) = self._shim(NewThread)
        with warnings.catch_warnings():
            warnings.simplefilter('error')
            # the sequence jaydebeapi runs in _jdbc_connect_jpype()
            if not fake.isThreadAttachedToJVM():
                fake.attachThreadToJVM()
            self.assertTrue(fake.isThreadAttachedToJVM())
        self.assertTrue(NewThread.attached)
        self.assertEqual((old_is_attached.calls, old_attach.calls), (0, 0))

    def test_falls_back_without_new_api(self):
        fake, (old_is_attached, old_attach) = self._shim(OldThread)
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            self.assertFalse(fake.isThreadAttachedToJVM())
            fake.attachThreadToJVM()
        self.assertEqual((old_is_attached.calls, old_attach.calls), (1, 1))

    def test_shim_applied_once(self):
        fake, _ = self._shim(NewThread)
        shimmed = fake.isThreadAttachedToJVM
        with mock.patch.dict(sys.modules, {'jpype': fake}):
            tools._shim_jpype_thread_attach()
        self.assertIs(fake.isThreadAttachedToJVM, shimmed)

    def test_installed_on_real_jpype(self):
        import jpype
        self.assertTrue(getattr(jpype.isThreadAttachedToJVM, '_dbmsbenchmarker_shim', False))
        self.assertTrue(getattr(jpype.attachThreadToJVM, '_dbmsbenchmarker_shim', False))

    def test_jaydebeapi_still_calls_shimmed_functions(self):
        # if a jaydebeapi release stops calling these, the shim is no longer needed
        source = inspect.getsource(jaydebeapi._jdbc_connect_jpype)
        self.assertIn('jpype.isThreadAttachedToJVM()', source)
        self.assertIn('jpype.attachThreadToJVM()', source)


if __name__ == '__main__':
    unittest.main()
