"""
Version numbers of the format of a result folder.

``protocol.json`` and ``evaluation.json`` hold a ``format_version``, an integer that does not depend on the version of
the package. A number is increased only if earlier versions cannot read the file correctly any more, not if something
is added. The two numbers are separate, since an old measurement can be evaluated again by a newer version.

The formats are described in docs/Format-Protocol-<number>.md and docs/Format-Evaluation-<number>.md. A new number gets
a new page, the old one stays.
"""
import json
import logging
import os

from dbmsbenchmarker.exceptions import ResultFormatError

logger = logging.getLogger(__name__)

#: key of the number in both files
KEY = 'format_version'
#: format of protocol.json and of the files with the measurements
PROTOCOL_FORMAT = 1
#: format of evaluation.json and the Parquet files it names
EVALUATION_FORMAT = 1


def _check(content, known, filename, hint):
    """
    Checks the format number of a file.

    :param content: Content of the file (dict)
    :param known: Newest format this version can read
    :param filename: Name of the file, for the message
    :param hint: What to do about a newer format, for the message
    :return: The number, None if the file has none
    :raises ResultFormatError: If the format is newer than known, or the number is not a positive integer
    """
    version = content.get(KEY)
    if version is None:
        return None
    if isinstance(version, bool) or not isinstance(version, int) or version < 1:
        raise ResultFormatError(f"{filename} has the invalid {KEY} {version!r}")
    if version > known:
        raise ResultFormatError(f"{filename} has format {version}, this version of DBMS-Benchmarker reads formats up "
                                f"to {known}. {hint}")
    return version


def check_protocol(protocol, filename):
    """
    Checks the format of a protocol. One without a number is from before the numbers and read as well as possible.

    :param protocol: Content of protocol.json
    :param filename: Name of the file, for the message
    :return: The number, None if the file has none
    :raises ResultFormatError: If this version cannot read the format
    """
    return _check(protocol, PROTOCOL_FORMAT, filename, "Use a newer version.")


def check_protocol_file(folder):
    """
    Checks the format of ``protocol.json`` in a folder before the folder is changed. A missing or broken file is no
    matter of the format and is treated where the protocol is read.

    :param folder: Result folder
    :raises ResultFormatError: If this version cannot read the format
    """
    filename = os.path.join(folder, 'protocol.json')
    try:
        with open(filename) as file:
            protocol = json.load(file)
    except (FileNotFoundError, ValueError):
        return
    check_protocol(protocol, filename)


def check_evaluation(evaluation, filename):
    """
    Checks the format of an evaluation. One without a number gives a warning: it was computed by an earlier version,
    and bug fixes since then can have changed numbers.

    :param evaluation: Content of evaluation.json
    :param filename: Name of the file, for the message
    :return: The number, None if the file has none
    :raises ResultFormatError: If this version cannot read the format
    """
    again = "dbmsbenchmarker read -r {} -e {}".format(*os.path.split(os.path.dirname(os.path.abspath(filename))))
    version = _check(evaluation, EVALUATION_FORMAT, filename, f"Use a newer version, or evaluate again: {again}")
    if version is None:
        logger.warning(f"{filename} has no {KEY}, an earlier version has written it. It is used, but values may "
                       f"differ from those of this version. To evaluate again: {again}")
    return version
