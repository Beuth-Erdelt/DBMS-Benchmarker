"""
    Classes for randomizing queries of the Python Package DBMS Benchmarker
    Copyright (C) 2020  Patrick Erdelt

    This program is free software: you can redistribute it and/or modify
    it under the terms of the GNU Affero General Public License as
    published by the Free Software Foundation, either version 3 of the
    License, or (at your option) any later version.

    This program is distributed in the hope that it will be useful,
    but WITHOUT ANY WARRANTY; without even the implied warranty of
    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
    GNU Affero General Public License for more details.

    You should have received a copy of the GNU Affero General Public License
    along with this program.  If not, see <https://www.gnu.org/licenses/>.
"""
import os
import random
import time
import pandas as pd
from dateutil.relativedelta import relativedelta
import logging

logger = logging.getLogger(__name__)


demoparameters = {
    'first': {
        'type': "integer",
        'range': [1,10]
    },
    'second': {
        'type': "float",
        'range': [1,10]
    },
    'third': {
        'type': "list",
        'range': ['a','b','c']
    },
    'forth': {
        'type': "date",
        'range': ["2008-01-01", "2009-01-01"]
    },
    'fifth': {
        'type': "dict",
        'range': {"AFRICA": ["MOROCCO", "ALGERIA", "MOZAMBIQUE", "ETHIOPIA", "KENYA"],
"AMERICA": ["CANADA", "UNITED STATES", "ARGENTINA", "PERU", "BRAZIL"],
"ASIA": ["INDIA", "JAPAN", "INDONESIA", "VIETNAM", "CHINA"],
"EUROPE": ["GERMANY", "ROMANIA", "UNITED KINGDOM", "FRANCE", "RUSSIA"],
"MIDDLE EAST": ["IRAQ", "EGYPT", "SAUDI ARABIA", "JORDAN", "IRAN"]}
    }
}

#: parameters that hold for the complete workload, those of the experiment loaded last. A program may assign a dict
#: before it loads an experiment; its values win over those of queries.config then
defaultParameters = {}


class LoadedParameters(dict):
    """
    The defaultParameters of a loaded experiment; they know their result folder, unlike a dict a program assigns.
    """
    folder = None

    @classmethod
    def of(cls, path, stored):
        """
        The parameters of an experiment: the stored ones, and over them those a program has assigned to
        defaultParameters. Parameters of another experiment loaded before are left out.

        :param path: Result folder of the experiment
        :param stored: Dict, ``defaultParameters`` of its queries.config
        :return: LoadedParameters
        """
        given = {} if of_other_experiment(path) else defaultParameters
        parameters = cls({**stored, **given})
        parameters.folder = _folder(path)
        return parameters


def _folder(path):
    """A path in a form that can be compared."""
    return os.path.normcase(os.path.abspath(path))


def of_other_experiment(path):
    """
    Do the current defaultParameters come from loading another experiment?

    :param path: Result folder of the experiment
    :return: False if they were loaded for this folder, or if a program assigned them
    """
    return isinstance(defaultParameters, LoadedParameters) and defaultParameters.folder != _folder(path)


def generateParameters(parameters, number):
    """
    Draws random values for the parameters of a query, once per run.

    A parameter definition without ``size`` gets ``size = 1`` (the dict is changed). A value that is a list
    (``size`` > 1, or type ``dict``) becomes numbered names: ``NAME1``, ``NAME2``, ...

    :param parameters: Dict, name to definition: ``type`` (a method of randomizer), ``range``, optionally ``size``
    :param number: Number of runs
    :return: List with one dict per run, name to value
    """
    result = []
    for i in range(0, number):
        result.append({})
        for k, v in parameters.items():
            if 'size' not in v:
                v['size'] = 1
            w = randomizer(v).value
            if type(w) == list:  # noqa: E721
                for j, value in enumerate(w):
                    result[i][k+str(j+1)] = value
            else:
                result[i][k] = w
    logger.debug(result)
    return result


class randomizer():
    """
    Draws one random value for a parameter definition; the result is in ``value``.

    :param parameter: Definition with ``type`` (the name of the method that draws), ``range`` and ``size``
    """
    def __init__(self, parameter):
        f = getattr(self, parameter['type'])
        self.value = f(parameter)
        logger.debug(parameter)
    def integer(self, parameter):
        """
        Integers from ``range = [min, max]`` (both included), ``size`` of them without repetition.

        :param parameter: Definition with ``range`` and ``size``
        :return: An int if ``size`` is 1, else a list of ints
        """
        l = parameter['range']  # noqa: E741
        size = parameter['size']
        l2 = list(range(l[0],l[1]+1))
        resultlist = random.sample(l2,size)
        value = resultlist[0] if size == 1 else resultlist
        return value
    def float(self, parameter):
        """
        A float from ``range = [min, max]``, uniformly distributed.

        :param parameter: Definition with ``range``
        :return: Float
        """
        l = parameter['range']  # noqa: E741
        return random.uniform(l[0],l[1])
    def list(self, parameter):
        """
        Entries of the list ``range``, ``size`` of them without repetition.

        :param parameter: Definition with ``range`` and ``size``
        :return: An entry if ``size`` is 1, else a list of entries
        """
        l = parameter['range']  # noqa: E741
        size = parameter['size']
        resultlist = random.sample(l,size)
        value = resultlist[0] if size == 1 else resultlist
        return value
    def date(self, parameter):
        """
        A day between the two dates of ``range`` (``YYYY-MM-DD``), uniformly distributed.

        :param parameter: Definition with ``range``
        :return: Date as ``YYYY-MM-DD``
        """
        # inspired by
        l = parameter['range']  # noqa: E741
        dateformat = '%Y-%m-%d'
        stime = time.mktime(time.strptime(l[0], dateformat))
        etime = time.mktime(time.strptime(l[1], dateformat))
        ptime = stime + random.random() * (etime - stime)
        return time.strftime(dateformat, time.localtime(ptime))
    def firstofmonth(self, parameter):
        """
        The first day of the month of the start date plus a random number of complete months that fit
        between the two dates of ``range``: from 2008-01-01 to 2008-03-01 the months January to March, from
        2008-01-15 to 2008-03-01 only January and February.

        :param parameter: Definition with ``range``, two dates
        :return: Date as ``YYYY-MM-01``
        """
        l = parameter['range']  # noqa: E741
        start = pd.Timestamp(l[0])
        end = pd.Timestamp(l[1])
        # complete months between
        diff = relativedelta(end,start).years * 12 + relativedelta(end,start).months
        m = random.randrange(0, diff+1)
        new = start+relativedelta(months=m)
        return new.strftime("%Y-%m-01")
    def firstofyear(self, parameter):
        """
        The first day of a year between the two years of ``range`` (both included).

        :param parameter: Definition with ``range = [first year, last year]`` as ints
        :return: Date as ``YYYY-01-01``
        """
        l = parameter['range']  # noqa: E741
        year = l[0]+random.randrange(0, l[1]-l[0]+1)
        return str(year)+"-01-01"
    def hexcode(self, parameter):
        """
        Integers from ``range = [min, max]`` as upper case hexadecimal digits, ``size`` of them without repetition.

        :param parameter: Definition with ``range`` and ``size``
        :return: A string if ``size`` is 1, else a list of strings
        """
        l = parameter['range']  # noqa: E741
        size = parameter['size']
        l2 = list(range(l[0],l[1]+1))
        resultlist = random.sample(l2,size)
        resultlist = [str(hex(i)).upper()[2:] for i in resultlist]
        value = resultlist[0] if size == 1 else resultlist
        return value
    def dict(self, parameter):
        """
        A key of the dict ``range`` and one entry of its list, e.g. a region and one of its nations.

        :param parameter: Definition with ``range``, a dict of lists
        :return: List ``[key, entry]``; generateParameters() names them ``NAME1`` and ``NAME2``
        """
        d = parameter['range']
        k = list(d.keys())[random.randrange(len(d.keys()))]
        k2 = random.randrange(len(d[k]))
        v = d[k][k2]
        return [k, v]
