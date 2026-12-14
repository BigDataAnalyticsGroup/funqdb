#
#    This is funqDB, a query processing library and system built around FDM and FQL.
#
#    Copyright (C) 2026 Prof. Dr. Jens Dittrich, Saarland University
#
#    This program is free software: you can redistribute it and/or modify
#    it under the terms of the GNU Affero General Public License as
#    published by the Free Software Foundation, either version 3 of the
#    License, or (at your option) any later version.
#
#    This program is distributed in the hope that it will be useful,
#    but WITHOUT ANY WARRANTY; without even the implied warranty of
#    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#    GNU Affero General Public License for more details.
#
#    You should have received a copy of the GNU Affero General Public License
#    along with this program.  If not, see <https://www.gnu.org/licenses/>.
#
#

"""Fixtures shared by the transpiler tests."""

from collections.abc import Iterator

import pytest

from benchmarks.datasets.registry import DATASETS, LiveDatasets


@pytest.fixture(scope="session")
def datasets() -> Iterator[LiveDatasets]:
    """The session's open datasets, by dataset key: ``datasets.get(case.dataset)``.
    A test that ran a mutating script discards its dataset; the connections still
    open are closed on teardown."""
    live = LiveDatasets(DATASETS)
    yield live
    live.close()
