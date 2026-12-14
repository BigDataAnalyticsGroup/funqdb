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

"""Tests of the tool that updates the expected FQL of the catalog cases."""

import json
import sys
from pathlib import Path

import pytest

from tests.benchmarks.tools.update_expected_fql import Statistic, main, update

MULTI_LINE_CASES = """CASES = [
    Case(
        "a",
        "SELECT 1",
        expected_fql="project(dbf.title, 'title')"
        ".result",
        dataset="movies",
    ),
    Case(
        "b",
        "SELECT 2",
        dataset="job",
    ),
]
"""


def write_cases(directory: Path, source: str) -> Path:
    """The path of a new case file in `directory` that holds `source`."""
    cases_path = directory / "cases.py"
    encoded = source.encode("utf-8")
    cases_path.write_bytes(encoded)
    return cases_path


def passed_case(id: str, fql: str) -> dict[str, object]:
    """A report case that rendered `fql`, ran it and matched, as far as the tool reads it."""
    statuses = {"render": True, "execute": True, "match": True}
    return {
        "id": id,
        "output": fql,
        "statuses": statuses,
        "error": None,
        "limitation": None,
    }


def write_report(directory: Path, fql_by_id: dict[str, str]) -> Path:
    """The path of a new report in `directory` with one passed case per entry of `fql_by_id`."""
    cases = [passed_case(id, fql) for id, fql in fql_by_id.items()]
    return write_report_cases(directory, cases)


def write_report_cases(directory: Path, cases: list[dict[str, object]]) -> Path:
    """The path of a new report in `directory` that holds `cases`."""
    report = {"cases": cases}
    text = json.dumps(report)
    report_path = directory / "report.json"
    report_path.write_text(text, encoding="utf-8")
    return report_path


def read_arguments(cases_path: Path) -> dict[str, dict[str, object]]:
    """The keyword arguments of each `Case` call that the case file runs, by case id."""
    arguments_by_id: dict[str, dict[str, object]] = {}

    def record_case(id: str, sql: str, **arguments: object) -> None:
        """Record the keyword arguments of one `Case` call."""
        arguments_by_id[id] = arguments

    source = cases_path.read_text(encoding="utf-8")
    exec(source, {"Case": record_case})
    return arguments_by_id


def test_update_keeps_a_file_whose_pins_match(tmp_path: Path) -> None:
    """A pin that equals the rendered FQL counts as unchanged and the file stays."""
    source = 'CASES = [Case("a", "SELECT 1", expected_fql="dbf.title")]\n'  # one pin
    cases_path = write_cases(tmp_path, source)  # the case file
    report_path = write_report(tmp_path, {"a": "dbf.title"})  # renders the same FQL

    statistic = update(cases_path, report_path, dry_run=False)  # nothing to change

    assert statistic == Statistic(unchanged=1)  # the pin is counted, as unchanged only
    assert cases_path.read_text(encoding="utf-8") == source  # the file is untouched


def test_update_ignores_a_case_without_rendered_fql(tmp_path: Path) -> None:
    """A report case with an empty output changes no pin and is not counted."""
    source = 'CASES = [Case("a", "SELECT 1", expected_fql="dbf.title")]\n'  # one pin
    cases_path = write_cases(tmp_path, source)  # the case file
    report_path = write_report(tmp_path, {"a": ""})  # the case rendered no FQL

    statistic = update(cases_path, report_path, dry_run=False)  # nothing to change

    assert statistic == Statistic()  # not updated, not unchanged, not missing
    assert cases_path.read_text(encoding="utf-8") == source  # the pin stays


def test_update_ignores_a_call_that_is_no_case(tmp_path: Path) -> None:
    """Only calls of `Case` get a pin, so the report case counts as missing."""
    source = 'CASES = [Other("a", "SELECT 1")]\n'  # same shape, another callable
    cases_path = write_cases(tmp_path, source)  # the case file
    report_path = write_report(tmp_path, {"a": "dbf.title"})  # FQL for the same id

    statistic = update(cases_path, report_path, dry_run=False)  # nothing to change

    assert statistic == Statistic(missing=1)  # the file holds no case `a`
    assert cases_path.read_text(encoding="utf-8") == source  # the call is untouched


def test_update_counts_the_report_cases_the_file_lacks(tmp_path: Path) -> None:
    """Report cases without a `Case` in the file are counted as missing."""
    source = 'CASES = [Case("a", "SELECT 1", expected_fql="dbf.title")]\n'  # only `a`
    cases_path = write_cases(tmp_path, source)  # the case file
    fql_by_id = {"a": "dbf.title", "b": "dbf.name", "c": "dbf.cast"}  # two more ids
    report_path = write_report(tmp_path, fql_by_id)  # the report with three cases

    statistic = update(cases_path, report_path, dry_run=False)  # nothing to change

    assert statistic == Statistic(unchanged=1, missing=2)  # `b` and `c` are missing


def test_update_keeps_the_pin_of_a_case_whose_stage_failed(tmp_path: Path) -> None:
    """A failed stage without a limitation is a broken run: its FQL is no pin."""
    source = 'CASES = [Case("a", "SELECT 1", expected_fql="dbf.title")]\n'  # one pin
    cases_path = write_cases(tmp_path, source)  # the case file
    failed = passed_case("a", "dbf.broken")  # rendered FQL that differs from the pin
    failed["statuses"] = {"render": True, "execute": False, "match": None}  # FQL fails
    report_path = write_report_cases(tmp_path, [failed])  # the report of that run

    statistic = update(cases_path, report_path, dry_run=False)  # nothing to change

    assert statistic == Statistic(skipped=1)  # counted, so the user sees it
    assert cases_path.read_text(encoding="utf-8") == source  # the pin stays


def test_update_keeps_the_pin_of_a_case_with_an_error_and_no_limitation(
    tmp_path: Path,
) -> None:
    """An error that no limitation explains is a broken run too."""
    source = 'CASES = [Case("a", "SELECT 1", expected_fql="dbf.title")]\n'  # one pin
    cases_path = write_cases(tmp_path, source)  # the case file
    failed = passed_case("a", "dbf.broken")  # rendered FQL that differs from the pin
    failed["error"] = "ResultMismatch: the rows differ"  # each stage ran, rows differ
    report_path = write_report_cases(tmp_path, [failed])  # the report of that run

    statistic = update(cases_path, report_path, dry_run=False)  # nothing to change

    assert statistic == Statistic(skipped=1)  # counted, so the user sees it
    assert cases_path.read_text(encoding="utf-8") == source  # the pin stays


def test_update_replaces_the_pin_of_a_case_that_fails_for_its_limitation(
    tmp_path: Path,
) -> None:
    """A limitation case fails on purpose after rendering, and its FQL is still pinned."""
    source = 'CASES = [Case("a", "SELECT 1", reaches=Stage.EXECUTE, expected_fql="old")]\n'  # stale
    cases_path = write_cases(tmp_path, source)  # the case file
    limited = passed_case("a", "dbf.title")  # the new rendered FQL
    limited["statuses"] = {"render": True, "execute": True, "match": False}  # by design
    limited["error"] = "ResultMismatch: the rows differ"  # what the limitation explains
    limited["limitation"] = {"name": "NULL_IN_GROUPING"}  # the case documents it
    report_path = write_report_cases(tmp_path, [limited])  # the report of that run

    statistic = update(cases_path, report_path, dry_run=False)  # rewrite the pin

    assert statistic == Statistic(updated=1)  # a limitation is no broken run


def test_update_keeps_the_pin_of_a_script_cut_short_before_the_stage_it_claims(
    tmp_path: Path,
) -> None:
    """A script that stops at FQL Rendering holds the FQL of its first statements
    only, which is no pin for a case that claims to render."""
    source = 'CASES = [Case("a", "SELECT 1; SELECT 2", reaches=Stage.EXECUTE, expected_fql="one\\ntwo")]\n'  # fmt: skip
    cases_path = write_cases(tmp_path, source)  # a pin of both statements
    cut = passed_case("a", "one")  # the FQL of the first statement only
    cut["statuses"] = {"render": False, "execute": None, "match": None}  # 2nd fails
    cut["limitation"] = {"name": "NULL_IN_GROUPING"}  # the case documents one
    report_path = write_report_cases(tmp_path, [cut])  # the report of that run

    statistic = update(cases_path, report_path, dry_run=False)  # nothing to change

    assert statistic == Statistic(skipped=1)  # the partial FQL is not written
    assert cases_path.read_text(encoding="utf-8") == source  # the pin stays


def test_update_replaces_the_pin_of_a_script_that_claims_to_stop_before_rendering(
    tmp_path: Path,
) -> None:
    """Such a case pins the FQL of the statements before the failing one."""
    source = 'CASES = [Case("a", "SELECT 1; SELECT 2", reaches=Stage.PARSE_IR, expected_fql="old")]\n'  # fmt: skip
    cases_path = write_cases(tmp_path, source)  # a stale pin of the first statement
    partial = passed_case("a", "one")  # the FQL of the first statement only
    partial["statuses"] = {
        "render": False,
        "execute": None,
        "match": None,
    }  # as claimed
    partial["limitation"] = {"name": "PROJECTED_NAME_COLLISION"}  # stops the second
    report_path = write_report_cases(tmp_path, [partial])  # the report of that run

    statistic = update(cases_path, report_path, dry_run=False)  # rewrite the pin

    assert statistic == Statistic(updated=1)  # the partial FQL is the expected one


def test_update_replaces_a_changed_pin(tmp_path: Path) -> None:
    """A pin that differs from the rendered FQL is replaced; other arguments stay."""
    source = 'CASES = [Case("a", "SELECT 1", expected_fql="old", dataset="job")]\n'  # a stale pin
    cases_path = write_cases(tmp_path, source)  # a pin before another argument
    report_path = write_report(tmp_path, {"a": "dbf.title"})  # the new rendered FQL

    statistic = update(cases_path, report_path, dry_run=False)  # rewrite the pin

    arguments = read_arguments(cases_path)  # run the rewritten file
    assert statistic == Statistic(updated=1)  # one pin changed
    assert arguments == {"a": {"expected_fql": "dbf.title", "dataset": "job"}}  # both


def test_update_quotes_the_fql_as_a_python_string(tmp_path: Path) -> None:
    """FQL with both quote characters and a backslash reads back unchanged."""
    source = 'CASES = [Case("a", "SELECT 1", expected_fql="old")]\n'  # one stale pin
    cases_path = write_cases(tmp_path, source)  # the case file
    fql = """where(dbf.t, "it's", '\\n')"""  # both quotes and a backslash escape
    report_path = write_report(tmp_path, {"a": fql})  # the new rendered FQL

    update(cases_path, report_path, dry_run=False)  # rewrite the pin

    arguments = read_arguments(cases_path)  # run the rewritten file
    assert arguments["a"]["expected_fql"] == fql  # the string survives the quoting


def test_update_replaces_a_pin_after_non_ascii_text(tmp_path: Path) -> None:
    """Text of several bytes per character before the pin does not shift the edit."""
    comment = "# Größe\n"  # umlauts on a line before the pin
    case = 'CASES = [Case("ä", "SELECT \'öü\'", expected_fql="old")]\n'  # and beside it
    cases_path = write_cases(tmp_path, comment + case)  # the case file, as UTF-8
    report_path = write_report(tmp_path, {"ä": "dbf.title"})  # the new rendered FQL

    update(cases_path, report_path, dry_run=False)  # rewrite the pin

    updated_case = "CASES = [Case(\"ä\", \"SELECT 'öü'\", expected_fql='dbf.title')]\n"  # the new pin
    expected = comment + updated_case  # only the pin differs
    assert cases_path.read_text(encoding="utf-8") == expected  # at the right bytes


def test_update_replaces_a_pin_of_several_lines(tmp_path: Path) -> None:
    """A pin written as adjacent string literals over two lines is replaced whole."""
    cases_path = write_cases(tmp_path, MULTI_LINE_CASES)  # `a` has a two-line pin
    report_path = write_report(tmp_path, {"a": "dbf.title"})  # the new rendered FQL

    statistic = update(cases_path, report_path, dry_run=False)  # rewrite the pin

    arguments = read_arguments(cases_path)  # run the rewritten file
    assert statistic == Statistic(updated=1)  # `b` is not in the report
    assert arguments["a"] == {"expected_fql": "dbf.title", "dataset": "movies"}  # whole


def test_update_adds_a_pin_after_the_sql(tmp_path: Path) -> None:
    """A case without a pin gets one on its own line, indented as its id."""
    cases_path = write_cases(tmp_path, MULTI_LINE_CASES)  # `b` has no pin
    report_path = write_report(tmp_path, {"b": "dbf.name"})  # rendered FQL for `b`

    statistic = update(cases_path, report_path, dry_run=False)  # add the pin

    added = "        \"SELECT 2\",\n        expected_fql='dbf.name',\n        dataset="  # `b` with its pin
    assert statistic == Statistic(added=1)  # `a` is not in the report
    assert added in cases_path.read_text(encoding="utf-8")  # between sql and dataset


def test_update_adds_a_pin_to_a_case_of_two_arguments(tmp_path: Path) -> None:
    """The added pin is valid with no argument after the SQL."""
    source = 'CASES = [Case("a", "SELECT 1")]\n'  # no pin and no trailing comma
    cases_path = write_cases(tmp_path, source)  # the case file
    report_path = write_report(tmp_path, {"a": "dbf.title"})  # the rendered FQL

    update(cases_path, report_path, dry_run=False)  # add the pin

    arguments = read_arguments(cases_path)  # the rewritten file still runs
    assert arguments == {"a": {"expected_fql": "dbf.title"}}  # the pin is the only one


def test_update_changes_several_cases_of_one_file(tmp_path: Path) -> None:
    """Edits of different lengths in one file do not shift each other."""
    source = (
        "CASES = [\n"
        '    Case("a", "SELECT 1", expected_fql="old"),\n'  # stale pin
        '    Case("b", "SELECT 2"),\n'  # no pin
        '    Case("c", "SELECT 3", expected_fql="dbf.cast"),\n'  # current pin
        '    Case("d", "SELECT 4", expected_fql="a much longer old pin"),\n'  # stale
        "]\n"
    )
    cases_path = write_cases(tmp_path, source)  # the case file
    fql_by_id = {"a": "project(dbf.title, 'title').result", "b": "dbf.name"}  # longer
    fql_by_id |= {"c": "dbf.cast", "d": "dbf.t", "e": "dbf.x"}  # same, shorter, absent
    report_path = write_report(tmp_path, fql_by_id)  # the report with five cases

    statistic = update(cases_path, report_path, dry_run=False)  # rewrite the file

    arguments_by_id = read_arguments(cases_path)  # run the rewritten file
    pins = {
        id: arguments["expected_fql"] for id, arguments in arguments_by_id.items()
    }  # the pin of each case
    del fql_by_id["e"]  # the file has no case `e`
    assert statistic == Statistic(updated=2, added=1, unchanged=1, missing=1)  # each
    assert pins == fql_by_id  # every pin now equals its rendered FQL


def test_update_twice_changes_nothing_the_second_time(tmp_path: Path) -> None:
    """After an update, every pin of the report is unchanged."""
    cases_path = write_cases(tmp_path, MULTI_LINE_CASES)  # one stale pin, one absent
    report_path = write_report(tmp_path, {"a": "dbf.title", "b": "dbf.name"})  # both
    update(cases_path, report_path, dry_run=False)  # the first update writes both
    first = cases_path.read_bytes()  # the file after the first update

    statistic = update(cases_path, report_path, dry_run=False)  # the second update

    assert statistic == Statistic(unchanged=2)  # the added pin is found again
    assert cases_path.read_bytes() == first  # and the file stays


def test_update_dry_run_writes_no_file(tmp_path: Path) -> None:
    """A dry run returns the statistic of the update and leaves the file."""
    cases_path = write_cases(tmp_path, MULTI_LINE_CASES)  # one stale pin, one absent
    report_path = write_report(tmp_path, {"a": "dbf.title", "b": "dbf.name"})  # both

    statistic = update(cases_path, report_path, dry_run=True)  # plan only

    assert statistic == Statistic(updated=1, added=1)  # what an update would do
    assert cases_path.read_text(encoding="utf-8") == MULTI_LINE_CASES  # not written


def test_main_updates_the_given_file_and_prints_the_statistic(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """`--cases` and `--report` select the files; the counts are printed by action."""
    cases_path = write_cases(tmp_path, MULTI_LINE_CASES)  # one stale pin, one absent
    fql_by_id = {"a": "dbf.title", "b": "dbf.name", "c": "dbf.x", "d": "dbf.y"}  # 4
    report_path = write_report(tmp_path, fql_by_id)  # `c` and `d` are not in the file
    argv = ["update", "--cases", str(cases_path), "--report", str(report_path)]  # paths
    monkeypatch.setattr(sys, "argv", argv)  # the command line of this run

    main()  # update the file

    printed = capsys.readouterr().out  # the one line `main` prints
    arguments = read_arguments(cases_path)
    expected = "updated 1, added 1, unchanged 0, skipped 0, absent from cases 2\n"  # fmt: skip
    assert printed == expected  # the counts by action
    assert arguments["b"]["expected_fql"] == "dbf.name"  # the file was written


def test_main_dry_run_prints_what_would_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """`--dry-run` prints the counts as intentions and writes no file."""
    cases_path = write_cases(tmp_path, MULTI_LINE_CASES)  # one stale pin, one absent
    report_path = write_report(tmp_path, {"a": "dbf.title"})  # FQL for `a` only
    argv = ["update", "--cases", str(cases_path), "--report", str(report_path)]  # paths
    argv.append("--dry-run")  # plan only
    monkeypatch.setattr(sys, "argv", argv)  # the command line of this run

    main()  # plan the update

    printed = capsys.readouterr().out
    expected = "would have updated 1, would have added 0, unchanged 0, skipped 0, absent from cases 0\n"  # fmt: skip
    assert printed == expected  # the prefix marks both write actions
    assert cases_path.read_text(encoding="utf-8") == MULTI_LINE_CASES  # not written
