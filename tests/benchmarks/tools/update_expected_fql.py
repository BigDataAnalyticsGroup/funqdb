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

"""Update the expected FQL strings of the test case catalog from the current test report.
Run it after an intentional renderer change. It sets all expected strings in one step
instead of by hand. Review the diff, then run the suite again.

    uv run python -m tests.benchmarks.tools.update_expected_fql [--cases path] [--report path] [--dry-run]
"""

import argparse
import ast
import json
from dataclasses import dataclass, field
from pathlib import Path

_ROOT = Path(__file__).resolve().parent
_CASES_PATH = _ROOT / "testcases" / "feature_cases.py"
_FEATURES_PATH = _ROOT / "artifacts" / "SQL-Features.json"
# the key of FQL Rendering among the statuses of a report case
_RENDER_KEY = "render"
# the values of `reaches` of a case that stops before its FQL is rendered whole
_STAGES_BEFORE_RENDER = ("PARSE_SQL", "OPTIMIZE", "PARSE_IR")


@dataclass
class Statistic:
    """How many pins an update changed, added and kept, how many it skipped
    because the run of their case failed, and how many report cases the case file
    does not hold."""

    updated: int = 0
    added: int = 0
    unchanged: int = 0
    skipped: int = 0
    missing: int = 0


@dataclass(frozen=True)
class _Rendered:
    """The rendered FQL of one report case, and what its run says about it."""

    fql: str
    # no limitation explains a failed stage or an error: the FQL may be broken
    run_failed: bool
    # FQL Rendering passed for the whole script: the FQL is complete
    complete: bool


@dataclass(frozen=True)
class _Edit:
    """One replacement of the bytes from `start` up to `end`."""

    start: int
    end: int
    replacement: bytes


@dataclass(frozen=True)
class _EditPlan:
    """The edits that bring every pin up to date, and their statistic."""

    edits: list[_Edit] = field(default_factory=list)
    statistic: Statistic = field(default_factory=Statistic)


def update(cases_path: Path, features_path: Path, dry_run: bool) -> Statistic:
    """Rewrite the `expected_fql` strings in `cases_path` from `features_path`,
    returning the per-action statistic. Validates that the rewritten file still parses
    and that every edit now matches its target before touching disk."""
    raw = cases_path.read_bytes()
    rendered_by_id = _rendered_by_id(features_path)
    plan = _plan_edits(raw, rendered_by_id)
    if not plan.edits:
        return plan.statistic

    updated = _apply(raw, plan.edits)
    updated_source = updated.decode("utf-8")
    # the rewritten source must stay valid Python
    ast.parse(updated_source)
    residual = _plan_edits(updated, rendered_by_id)
    if residual.edits:
        raise RuntimeError("rewrite left pins out of sync with their targets")

    if not dry_run:
        cases_path.write_bytes(updated)
    return plan.statistic


def main() -> None:
    """Parse the command line and update the expected FQL of the cases."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--cases", type=Path, default=_CASES_PATH)
    parser.add_argument("--report", type=Path, default=_FEATURES_PATH)
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="report what would change without writing the file",
    )
    args = parser.parse_args()

    statistic = update(args.cases, args.report, args.dry_run)
    prefix = "would have " if args.dry_run else ""
    print(
        f"{prefix}updated {statistic.updated}, {prefix}added {statistic.added}, "
        f"unchanged {statistic.unchanged}, skipped {statistic.skipped}, "
        f"absent from cases {statistic.missing}"
    )


def _rendered_by_id(features_path: Path) -> dict[str, _Rendered]:
    """The non-empty rendered FQL (`output`) of each case in the SQL-Features
    artifact, with the outcome of its run."""
    report = json.loads(features_path.read_text(encoding="utf-8"))
    rendered_by_id: dict[str, _Rendered] = {}
    for case in report["cases"]:
        if not case["output"]:
            continue

        statuses = case["statuses"]
        failed = False in statuses.values() or case["error"] is not None
        run_failed = failed and case["limitation"] is None
        complete = statuses[_RENDER_KEY] is True
        rendered_by_id[case["id"]] = _Rendered(case["output"], run_failed, complete)
    return rendered_by_id


def _stops_before_render(case_call: ast.Call) -> bool:
    """Whether the `Case` call names a `reaches` before FQL Rendering, as in
    `reaches=Stage.PARSE_IR`: only then is a partial FQL the expected one."""
    reaches = next((k.value for k in case_call.keywords if k.arg == "reaches"), None)
    return isinstance(reaches, ast.Attribute) and reaches.attr in _STAGES_BEFORE_RENDER


def _byte_line_starts(raw: bytes) -> list[int]:
    """Byte offset of the first character of each 1-based source line, so an AST
    `(lineno, col_offset)` pair (col_offset is a UTF-8 byte offset) maps to an
    absolute index into `raw`."""
    starts = [0]
    for line in raw.split(b"\n"):
        starts.append(starts[-1] + len(line) + 1)
    return starts


def _plan_edits(raw: bytes, rendered_by_id: dict[str, _Rendered]) -> _EditPlan:
    """The edits that set every matched `Case`'s `expected_fql` to its rendered FQL.
    A case keeps its pin, and counts as skipped, when its run failed for no
    limitation or when its script was cut short before a stage the case claims.
    A case that claims to stop before FQL Rendering is not checked further: the tool
    does not know which of its statements is expected to fail."""
    source = raw.decode("utf-8")
    tree = ast.parse(source)
    line_starts = _byte_line_starts(raw)

    def offset(line: int, column: int) -> int:
        """The absolute byte index of `column` on the 1-based `line`."""
        return line_starts[line - 1] + column

    plan = _EditPlan()
    statistic = plan.statistic
    seen: set[str] = set()

    for node in ast.walk(tree):
        if not (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "Case"
            and node.args
            and isinstance(node.args[0], ast.Constant)
        ):
            continue

        case_id = node.args[0].value
        seen.add(case_id)
        if case_id not in rendered_by_id:
            continue
        rendered = rendered_by_id[case_id]
        cut_short = not rendered.complete and not _stops_before_render(node)
        if rendered.run_failed or cut_short:
            statistic.skipped += 1
            continue
        target = rendered.fql
        replacement_fql = repr(target).encode("utf-8")

        old_expected_fql = next(
            (k for k in node.keywords if k.arg == "expected_fql"), None
        )
        if old_expected_fql is None:
            # No expected_fql yet: insert `expected_fql=<repr>` right after the `sql` arg.
            # The leading comma keeps the insertion valid whether or not another
            # argument follows.
            indent = " " * node.args[0].col_offset
            at = offset(node.args[1].end_lineno, node.args[1].end_col_offset)
            insertion = f",\n{indent}expected_fql=".encode("utf-8") + replacement_fql
            edit = _Edit(at, at, insertion)
            plan.edits.append(edit)
            statistic.added += 1
        elif old_expected_fql.value.value == target:
            statistic.unchanged += 1
        else:
            start = offset(
                old_expected_fql.value.lineno, old_expected_fql.value.col_offset
            )
            end = offset(
                old_expected_fql.value.end_lineno, old_expected_fql.value.end_col_offset
            )
            edit = _Edit(start, end, replacement_fql)
            plan.edits.append(edit)
            statistic.updated += 1

    unseen = set(rendered_by_id) - seen
    statistic.missing = len(unseen)
    return plan


def _apply(raw: bytes, edits: list[_Edit]) -> bytes:
    """`raw` with every edit applied; edits are disjoint, so applying them back
    to front keeps the earlier offsets valid."""
    out = raw
    for edit in sorted(edits, key=lambda edit: edit.start, reverse=True):
        out = out[: edit.start] + edit.replacement + out[edit.end :]
    return out


if __name__ == "__main__":
    main()
