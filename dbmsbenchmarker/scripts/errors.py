"""
How the commands report the exceptions of the package.
"""
import contextlib
import sys

from dbmsbenchmarker.exceptions import BenchmarkerError


@contextlib.contextmanager
def exit_with_message():
    """
    Ends the command with the message of an exception of the package on stderr and exit code 1, without a traceback.
    Other exceptions are not expected and keep their traceback. Used as a context manager or a decorator.

    :raises SystemExit: If the package raised one of its exceptions
    """
    try:
        yield
    except BenchmarkerError as error:
        sys.exit(f'Error: {error}')
