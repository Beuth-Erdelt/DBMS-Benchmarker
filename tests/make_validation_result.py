"""
Records the result folder of tests/validations/sqlite_pipeline.zip.

Runs the benchmarker pods of tests/test_pipeline_sqlite.py against SQLite (needs Java
and the SQLite JDBC driver, see CONTRIBUTING) and zips the result folder as the pods
leave it: one subfolder per connection, the monitoring files per connection, before
merge.py. tests/test_result_validations.py evaluates it without Java.

Local paths in the text files (the database and the driver) are replaced by neutral
ones; the zip is not written if any file still contains the temporary folder, the home
folder or the user name.

Run from the repository root, then update the snapshot and review its diff:

    python tests/make_validation_result.py
    DBMSBENCHMARKER_UPDATE_SNAPSHOTS=1 python -m unittest tests.test_result_validations
"""
import getpass
import os
import shutil
import sys
import tempfile
import zipfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_benchmark_sqlite import REPO, find_jar, find_java  # noqa: E402
from test_pipeline_sqlite import CODE, run_benchmarker_pods  # noqa: E402

ZIP = os.path.join(REPO, 'tests', 'validations', 'sqlite_pipeline.zip')
NEUTRAL_DATABASE = '/data/shop.db'
NEUTRAL_JAR = '/jars/sqlite-jdbc.jar'
TEXT_SUFFIXES = ('.config', '.json', '.csv', '.log', '.txt', '.dict')


def private_strings(base):
    """Strings that must not appear in the zip: local folders and the user name."""
    home = os.path.expanduser('~')
    strings = {base, base.replace('/', '\\'), home, home.replace('\\', '/'), getpass.getuser()}
    return sorted(s for s in strings if s)


def neutralize(folder, replacements):
    """Replace local paths in the text files of a result folder."""
    for directory, _, files in os.walk(folder):
        for name in files:
            if not name.endswith(TEXT_SUFFIXES):
                continue
            path = os.path.join(directory, name)
            with open(path, encoding='utf-8') as file:
                text = file.read()
            for old, new in replacements:
                text = text.replace(old, new)
            with open(path, 'w', encoding='utf-8') as file:
                file.write(text)


def leaks(folder, strings):
    """Files that contain one of the strings, as bytes in UTF-8 or as JSON-escaped backslashes."""
    found = []
    for directory, _, files in os.walk(folder):
        for name in files:
            path = os.path.join(directory, name)
            with open(path, 'rb') as file:
                data = file.read()
            for s in strings:
                if s.encode() in data or s.replace('\\', '\\\\').encode() in data:
                    found.append((os.path.relpath(path, folder), s))
    return found


def main():
    jar = find_jar()
    if jar is None or not find_java():
        sys.exit('needs a Java runtime and the SQLite JDBC driver in tests/jars/ or DBMSBENCHMARKER_SQLITE_JAR')
    base = tempfile.mkdtemp(prefix='dbmsbenchmarker-validation-').replace('\\', '/')
    try:
        results = base + '/results'
        database = base + '/shop.db'
        steps = run_benchmarker_pods(results, database, jar)
        for step, process in steps.items():
            if process.returncode != 0:
                sys.exit(f'step "{step}" failed:\n{process.stdout[-3000:]}\n{process.stderr[-3000:]}')
        folder = results + '/' + CODE
        jar = jar.replace('\\', '/')
        neutralize(folder, [(database, NEUTRAL_DATABASE), (jar, NEUTRAL_JAR)])
        found = leaks(folder, private_strings(base))
        if found:
            sys.exit(f'local paths or names left in the result folder: {found}')
        with zipfile.ZipFile(ZIP, 'w', zipfile.ZIP_DEFLATED) as archive:
            for directory, _, files in sorted(os.walk(folder)):
                for name in sorted(files):
                    path = os.path.join(directory, name)
                    archive.write(path, os.path.relpath(path, results))
        print(f'{ZIP}: {os.path.getsize(ZIP)} bytes')
    finally:
        shutil.rmtree(base, ignore_errors=True)


if __name__ == '__main__':
    main()
