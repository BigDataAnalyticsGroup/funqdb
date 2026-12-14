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

"""The `Case` type of the test catalogs, and the expected outcome of a benchmark query."""

from dataclasses import dataclass

from benchmarks.datasets.registry import DATASETS
from benchmarks.tools.limitations import Limitation
from benchmarks.tools.pipeline.stages import Stage
from benchmarks.tools.render.config import Config


@dataclass(frozen=True)
class Case:
    """One catalog case: `sql` is expected to pass every stage up to `reaches`, and
    `expected_limitation` is set exactly when that documents a limitation. The run
    checks the limitation only where the pipeline raises one; for a case that fails
    while its FQL runs or at the row comparison, or is `render_only`, it is an
    unchecked diagnosis."""

    id: str
    sql: str
    reaches: Stage = Stage.MATCH
    expected_fql: str | None = None
    expected_limitation: Limitation | None = None
    dataset: str = "movies"
    render_only: bool = False
    config: Config = Config()

    def is_limitation(self) -> bool:
        """True when the case stops before the last stage its dataset checks:
        `Stage.MATCH` with data, `Stage.RENDER` without (so a JOB verdict depends on
        the locally generated data)."""
        last_checked = Stage.MATCH if DATASETS[self.dataset].has_data else Stage.RENDER
        return self.reaches < last_checked


@dataclass(frozen=True)
class ExpectedOutcome:
    """What a benchmark query is expected to do: the last stage it passes, and
    the limitation that stops it there, if any. `render_only` says it is never run."""

    reaches: Stage = Stage.MATCH
    limitation: Limitation | None = None
    render_only: bool = False
