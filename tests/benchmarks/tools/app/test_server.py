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

"""Tests of `benchmarks/tools/app/server.py`."""

import json
import re
import socket
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from http.client import HTTPConnection

import pytest

from benchmarks.datasets.registry import DATASETS, LiveDatasets
from benchmarks.tools.app import server as server_module
from benchmarks.tools.app.server import (
    MAX_BODY_BYTES,
    TranspilerApp,
    TranspilerServer,
)
from benchmarks.tools.pipeline.stages import FORWARD_STAGE_COLUMNS, Stage
from benchmarks.tools.render.config import Config

_INSERT_NOIR = (
    "INSERT INTO keyword (id, keyword, phonetic_code) VALUES (900, 'noir', 'N600')"
)
_SELECT_900 = "SELECT k.keyword FROM keyword k WHERE k.id = 900"
_SELECT_TITLES = "SELECT t.title FROM title t"

# long enough to open a dataset; a request that gets no answer fails its test
_TIMEOUT_SECONDS = 30


@dataclass(frozen=True)
class _Response:
    """The answer of the test server to one request."""

    status: int
    payload: bytes


def _inlined_constant(html: str, name: str) -> object:
    """The JSON value that a script of `html` assigns to the constant `name`."""
    literal = re.search(rf"const {name} = (.*);", html)[1]  # the inlined JSON
    return json.loads(literal)  # the value the page's script reads


def _request(
    server: TranspilerServer,
    method: str,
    path: str,
    body: dict[str, object] | None = None,
) -> _Response:
    """The answer of `server` to one HTTP request, with `body` sent as JSON."""
    connection = HTTPConnection(
        "127.0.0.1", server.server_port, timeout=_TIMEOUT_SECONDS
    )  # one connection
    request_body = json.dumps(body) if body is not None else None  # JSON, if any
    headers = {"Content-Type": "application/json"} if body is not None else {}  # JSON
    connection.request(method, path, body=request_body, headers=headers)  # send it
    response = connection.getresponse()  # wait for the answer
    payload = response.read()  # the whole body
    connection.close()  # free the connection
    return _Response(response.status, payload)  # status and body together


def _transpile(server: TranspilerServer, body: dict[str, object]) -> _Response:
    """The answer of the transpile endpoint of `server` to `body`."""
    return _request(server, "POST", "/api/transpile", body)  # one POST with JSON


def _raw_request(
    server: TranspilerServer,
    method: str,
    path: str,
    headers: dict[str, str],
    body: bytes = b"",
) -> int:
    """Send `body` to `path` with exactly `headers`; returns the status. A `Host`
    among `headers` replaces the one that names the server."""
    connection = HTTPConnection(
        "127.0.0.1", server.server_port, timeout=_TIMEOUT_SECONDS
    )  # one connection
    own_host = "Host" in headers  # then http.client must not add its own
    connection.putrequest(method, path, skip_host=own_host)  # the request line
    for name, value in headers.items():  # only the headers the test names
        connection.putheader(name, value)  # sent as given
    connection.endheaders(body)  # the bytes, exactly as given
    status = connection.getresponse().status  # the answer's status
    connection.close()  # free the connection
    return status  # e.g. 200 or 400


def _raw_post(server: TranspilerServer, headers: dict[str, str], body: bytes) -> int:
    """POST `body` as JSON to the transpile endpoint with `headers`; returns the status."""
    json_headers = {"Content-Type": "application/json", **headers}  # as the page sends
    return _raw_request(
        server, "POST", "/api/transpile", json_headers, body
    )  # the status of the answer


@pytest.fixture(scope="module")
def app() -> Iterator[TranspilerApp]:
    """One `TranspilerApp` for the module; its datasets are closed afterwards."""
    live = LiveDatasets(DATASETS)  # opens a dataset on first use
    yield TranspilerApp(live)  # the tests of the module share it
    live.close()  # closes every dataset that a test opened


@pytest.fixture
def fresh_live() -> Iterator[LiveDatasets]:
    """Datasets with none open yet, for tests that observe which ones are open."""
    live = LiveDatasets(DATASETS)  # nothing is open
    yield live  # one test uses it
    live.close()  # closes every dataset that the test opened


@pytest.fixture
def fresh_app(fresh_live: LiveDatasets) -> TranspilerApp:
    """A `TranspilerApp` on `fresh_live`."""
    return TranspilerApp(fresh_live)  # no dataset is open yet


@pytest.fixture(scope="module")
def http_server(app: TranspilerApp) -> Iterator[TranspilerServer]:
    """A live server for `app` on an ephemeral port, serving on a background thread."""
    server = TranspilerServer(("127.0.0.1", 0), app)  # port 0: any free port
    thread = threading.Thread(target=server.serve_forever, daemon=True)  # serves
    thread.start()  # requests are answered from now on
    yield server  # the tests of the module share it
    server.shutdown()  # stops serve_forever
    server.server_close()  # frees the port
    thread.join()  # the serving thread has ended


@pytest.fixture(scope="module")
def page(http_server: TranspilerServer) -> str:
    """The app page as `GET /` serves it."""
    response = _request(http_server, "GET", "/")  # the root page
    return response.payload.decode("utf-8")  # the HTML as text


def test_transpiler_app_transpile_raises_key_error_for_an_unknown_dataset(
    app: TranspilerApp,
) -> None:
    """A key that the datasets do not define is a caller bug, not a script failure."""
    with pytest.raises(KeyError):  # as the docstring of transpile states
        app.transpile("SELECT 1", "no_such_dataset")  # no dataset has this key


def test_transpiler_app_transpile_records_failure_stage(app: TranspilerApp) -> None:
    """A failing query yields a result marking the failed stage instead of raising."""
    result = app.transpile("SELECT FROM WHERE", "movies")  # unparseable SQL

    assert result.statuses[Stage.PARSE_SQL] is False  # the first stage failed
    assert result.statuses[Stage.EXECUTE] is None  # execution never ran
    assert result.statuses[Stage.MATCH] is None  # matching never ran
    assert result.error is not None  # the parser error is reported


def test_transpiler_app_transpile_render_only_dataset_skips_execution(
    app: TranspilerApp,
) -> None:
    """On a dataset without data, execution and matching stay unmeasured (None)."""
    sql = "SELECT t.a FROM test_table t"  # a query on the one schema-only table
    result = app.transpile(sql, "no_tables")  # no_tables has no data

    assert result.statuses[Stage.RENDER] is True  # the FQL still rendered
    assert result.fql == "project(dbf.test_table, 'a').result"  # the rendered FQL
    assert result.statuses[Stage.EXECUTE] is None  # no FDM data - never executed
    assert result.statuses[Stage.MATCH] is None  # no DuckDB data - never compared


def test_transpiler_app_transpile_data_backed_dataset_passes_every_stage(
    app: TranspilerApp,
) -> None:
    """A supported query on the data-backed movies dataset passes all six stages."""
    result = app.transpile(_SELECT_TITLES, "movies")  # one query

    assert result.statuses[Stage.PARSE_SQL] is True  # sqlglot parsed it
    assert result.statuses[Stage.OPTIMIZE] is True  # the optimizer rewrote it
    assert result.statuses[Stage.PARSE_IR] is True  # it has an IR
    assert result.statuses[Stage.RENDER] is True  # the IR rendered to FQL
    assert result.statuses[Stage.EXECUTE] is True  # the FQL ran on the FDM data
    assert result.statuses[Stage.MATCH] is True  # and agreed with DuckDB
    assert result.fql == "project(dbf.title, 'title').result"  # the default rendering
    assert result.sql_result == result.fql_result  # the same rows on both sides
    assert result.error is None  # no stage failed


def test_transpiler_app_transpile_renders_in_the_selected_styles(
    app: TranspilerApp,
) -> None:
    """A style the caller selects reaches the rendering and the result records it."""
    config = Config.from_settings(
        {"predicate_form": "LAMBDA", "attribute_access": "SUBSCRIPT"}
    )  # two axes moved off their default
    sql = "SELECT t.title FROM title t WHERE t.production_year = 1999"  # one filter
    result = app.transpile(sql, "movies", config)  # transpile takes a Config

    assert (
        result.fql
        == "project(filter_values(dbf['title'], lambda tf: 'production_year' in tf and tf['production_year'] == 1999), 'title').result"
    )  # rendered in both selected styles
    assert result.statuses[Stage.MATCH] is True  # and it still agrees with SQL


def test_transpiler_app_transpile_a_query_keeps_the_cached_dataset(
    fresh_app: TranspilerApp, fresh_live: LiveDatasets
) -> None:
    """Only a mutating script evicts: a query runs on the dataset the request before built."""
    fresh_app.transpile(_SELECT_900, "movies")  # builds the movies dataset
    cached = fresh_live.get("movies")  # the instance the next request will use

    result = fresh_app.transpile(_SELECT_900, "movies")  # a query, not a write

    assert result.mutates is False  # nothing to evict
    assert fresh_live.get("movies") is cached  # the same build serves on


def test_transpiler_app_transpile_a_mutating_script_leaves_no_change_behind(
    fresh_app: TranspilerApp,
) -> None:
    """After a mutating script the next request builds the dataset afresh."""
    script = f"{_INSERT_NOIR}; {_SELECT_900}"  # the insert.values catalog script

    first = fresh_app.transpile(script, "movies")  # runs on a fresh build
    again = fresh_app.transpile(script, "movies")  # the same keystroke pause, re-sent
    after = fresh_app.transpile(_SELECT_900, "movies")  # a plain query afterwards

    assert first.mutates is True  # the INSERT marks the script as mutating
    assert first.statuses[Stage.MATCH] is True  # both backends accepted the row
    assert again.statuses[Stage.MATCH] is True  # no duplicate: the insert was undone
    assert again.sql_result == "('noir',)"  # exactly one noir row in DuckDB
    assert after.mutates is False  # a query alone changes nothing
    assert after.sql_result == "(0 rows)"  # the row is gone from DuckDB
    assert after.statuses[Stage.MATCH] is True  # and the FDM agrees


def test_transpiler_app_transpile_a_write_that_fails_halfway_leaves_no_change_behind(
    fresh_app: TranspilerApp,
) -> None:
    """A write the FDM applies and DuckDB refuses still drops the dataset, so both sides agree again."""
    heist = "INSERT INTO keyword (id, keyword) VALUES (1, 'heist')"  # id 1 exists
    select_1 = "SELECT k.keyword FROM keyword k WHERE k.id = 1"  # dystopia's row

    failed = fresh_app.transpile(heist, "movies")  # FDM overwrites, DuckDB refuses
    after = fresh_app.transpile(select_1, "movies")  # runs on a fresh build

    assert failed.mutates is True  # the INSERT parsed, so it counts as a write
    assert failed.statuses[Stage.MATCH] is False  # DuckDB rejected the duplicate key
    assert after.sql_result == "('dystopia',)"  # DuckDB kept the original row
    assert after.fql_result == "('dystopia',)"  # and the rebuilt FDM has it too
    assert after.statuses[Stage.MATCH] is True  # so the backends agree again


def test_transpiler_app_transpile_runs_one_script_at_a_time(
    app: TranspilerApp, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two threads that call `transpile` at once run their scripts one after the other."""
    running: list[int] = []  # one entry per run that is in progress
    seen: list[int] = []  # per run: the runs in progress at its start, itself included
    second_started = threading.Event()  # set when the second thread runs

    def slow_run(*_: object) -> None:
        """Stands in for the pipeline: records the runs in progress, then takes a while."""
        running.append(1)  # this run started
        seen.append(len(running))  # 2 when another run is in progress
        second_started.wait(_TIMEOUT_SECONDS)  # the first run stays until then
        time.sleep(0.2)  # long enough for the second thread to reach its run
        running.pop()  # this run ended

    monkeypatch.setattr(
        "benchmarks.tools.app.server.run_live_script", slow_run
    )  # transpile calls the stand-in, so no dataset is opened
    first = threading.Thread(
        target=app.transpile, args=("SELECT 1", "movies")
    )  # one caller
    second = threading.Thread(
        target=app.transpile, args=("SELECT 2", "movies")
    )  # a second caller at the same time

    first.start()  # the first run starts and takes a while
    second.start()  # the second call arrives during the first run
    second_started.set()  # lets the first run go on
    first.join()  # the first run has ended
    second.join()  # the second run has ended

    assert seen == [1, 1]  # each run was alone; without the lock the second sees 2


def test_transpiler_server_rejects_unknown_paths_and_bad_bodies(
    http_server: TranspilerServer,
) -> None:
    """Unknown paths return 404; bodies without SQL or a known dataset return 400."""
    unknown_get = _request(http_server, "GET", "/unknown")  # unknown GET path
    unknown_post = _request(http_server, "POST", "/unknown")  # unknown POST path
    no_dataset = _transpile(http_server, {"sql": "SELECT 1"})  # missing dataset key
    empty_sql = _transpile(http_server, {"sql": "", "dataset": "movies"})  # empty SQL
    blank_sql = _transpile(
        http_server, {"sql": " \n\t", "dataset": "movies"}
    )  # SQL of white space only
    unknown_dataset = _transpile(
        http_server, {"sql": "SELECT 1", "dataset": "?"}
    )  # unknown dataset

    assert unknown_get.status == 404  # no such page
    assert unknown_post.status == 404  # no such endpoint
    assert no_dataset.status == 400  # the body lacks a required key
    assert empty_sql.status == 400  # nothing to transpile
    assert blank_sql.status == 400  # white space is no script either
    assert unknown_dataset.status == 400  # the key names no registered dataset


@pytest.mark.parametrize(
    "body",
    [
        {"sql": "SELECT 1", "dataset": {}},  # a dataset key that is not a name
        {
            "sql": "SELECT 1",
            "dataset": "movies",
            "settings": ["x"],
        },  # a list of settings
        {
            "sql": "SELECT 1",
            "dataset": "movies",
            "settings": {"predicate_form": ["x"]},  # a style that is not a name
        },
        {"sql": 1, "dataset": "movies"},  # sql that is not a string
        {
            "sql": "SELECT 1",
            "dataset": "movies",
            "settings": [["operator_naming", "SYMBOLS"]],  # pairs, not an object
        },
    ],
)
def test_transpiler_server_answers_a_malformed_body_with_400(
    http_server: TranspilerServer, body: dict[str, object]
) -> None:
    """A body of the wrong shape gets a 400 response rather than a dropped connection."""
    response = _transpile(http_server, body)  # one request

    assert response.status == 400  # rejected as a bad request, and answered


@pytest.mark.parametrize(
    "headers, body",
    [
        ({"Content-Length": "8"}, b"not json"),  # the body does not parse
        ({"Content-Length": "3"}, b"[1]"),  # JSON, but a list, not an object
        ({}, b""),  # no Content-Length, so the body's size is unknown
        ({"Content-Length": "-1"}, b""),  # a size that no body can have
    ],
)
def test_transpiler_server_answers_an_unreadable_body_with_400(
    http_server: TranspilerServer, headers: dict[str, str], body: bytes
) -> None:
    """A body the handler cannot read as a JSON object gets a 400 response."""
    status = _raw_post(http_server, headers, body)  # bytes exactly as given

    assert status == 400  # rejected as a bad request, and answered


def _own_origin(server: TranspilerServer, name: str = "127.0.0.1") -> str:
    """The origin of the page of `server` when the browser opened it under `name`."""
    return f"http://{name}:{server.server_port}"  # scheme, host and port


@pytest.mark.parametrize("name", ["127.0.0.1", "localhost"])
def test_transpiler_server_accepts_a_request_of_its_own_page(
    http_server: TranspilerServer, name: str
) -> None:
    """The page's own requests pass: `Host` and `Origin` name the server, the body is JSON."""
    host = f"{name}:{http_server.server_port}"  # how the browser names the server
    origin = _own_origin(http_server, name)  # a browser sends it with every POST
    body = json.dumps({"sql": _SELECT_TITLES, "dataset": "movies"}).encode()  # valid
    headers = {
        "Host": host,
        "Origin": origin,
        "Content-Type": "application/json; charset=utf-8",  # a parameter is fine
        "Content-Length": str(len(body)),
    }  # what the fetch of the page sends

    page_status = _raw_request(http_server, "GET", "/", {"Host": host})  # the page
    post_status = _raw_request(
        http_server, "POST", "/api/transpile", headers, body
    )  # the endpoint

    assert page_status == 200  # the page is served under both names
    assert post_status == 200  # and its request is answered


@pytest.mark.parametrize(
    "foreign",
    [
        {"Host": "evil.example:{port}"},  # DNS rebinding: a foreign name, our port
        {"Host": "127.0.0.1:1"},  # the right name with another port
        {"Origin": "http://evil.example"},  # a page of another site sends the request
        {"Origin": "null"},  # a sandboxed frame or a local file
        {"Content-Type": "text/plain"},  # needs no preflight, so any site may send it
    ],
)
def test_transpiler_server_rejects_a_foreign_post_with_403(
    http_server: TranspilerServer,
    monkeypatch: pytest.MonkeyPatch,
    foreign: dict[str, str],
) -> None:
    """A POST that does not come from the server's own page gets 403, and no script runs."""
    runs: list[str] = []  # one entry per script that reached the pipeline
    monkeypatch.setattr(
        http_server.app, "transpile", lambda sql, *_: runs.append(sql)
    )  # records instead of running
    body = json.dumps({"sql": _SELECT_TITLES, "dataset": "movies"}).encode()  # valid
    port = http_server.server_port  # the port a rebinding page would reach
    named = {
        name: value.format(port=port) for name, value in foreign.items()
    }  # filled in
    headers = {
        "Content-Type": "application/json",
        "Content-Length": str(len(body)),
        **named,
    }  # a valid request, except for the one foreign header

    status = _raw_request(http_server, "POST", "/api/transpile", headers, body)  # send

    assert status == 403  # refused
    assert runs == []  # before the script reached the pipeline


def test_transpiler_server_rejects_a_post_without_content_type_with_403(
    http_server: TranspilerServer,
) -> None:
    """A POST that does not say its body is JSON gets 403."""
    status = _raw_request(
        http_server, "POST", "/api/transpile", {"Content-Length": "2"}, b"{}"
    )  # no Content-Type header at all

    assert status == 403  # only application/json is accepted


def test_transpiler_server_rejects_a_get_under_a_foreign_host_with_403(
    http_server: TranspilerServer,
) -> None:
    """The page is not served under a name that is not the server's own."""
    foreign_host = f"evil.example:{http_server.server_port}"  # only the name differs
    status = _raw_request(
        http_server, "GET", "/", {"Host": foreign_host}
    )  # a foreign name that resolves to 127.0.0.1

    assert status == 403  # so a rebinding page cannot load the app as its own


def test_transpiler_server_reads_its_own_host_in_any_case(
    http_server: TranspilerServer,
) -> None:
    """A host name is case-insensitive, and spaces around it do not count."""
    own_host = f" LOCALHOST:{http_server.server_port} "  # as a client may spell it

    status = _raw_request(http_server, "GET", "/", {"Host": own_host})  # the page

    assert status == 200  # still the server's own name


@pytest.mark.parametrize("repeated", ["Host", "Origin", "Content-Type"])
def test_transpiler_server_rejects_a_header_sent_twice_with_400(
    http_server: TranspilerServer, repeated: str
) -> None:
    """A check that read only the first of two headers would let the second one pass unseen."""
    port = http_server.server_port  # the server's own port
    own = {
        "Host": f"127.0.0.1:{port}",
        "Origin": f"http://127.0.0.1:{port}",
        "Content-Type": "application/json",
    }  # the headers of the page's own request
    foreign = {
        "Host": f"evil.example:{port}",
        "Origin": "http://evil.example",
        "Content-Type": "text/plain",
    }  # what a foreign request would hide behind them
    body = json.dumps({"sql": _SELECT_TITLES, "dataset": "movies"}).encode()  # valid
    connection = HTTPConnection(
        "127.0.0.1", port, timeout=_TIMEOUT_SECONDS
    )  # one connection
    connection.putrequest("POST", "/api/transpile", skip_host=True)  # no Host added
    for name, value in own.items():  # the three checked headers
        connection.putheader(name, value)  # each once, as the page sends it
    connection.putheader(repeated, foreign[repeated])  # one of them a second time
    connection.putheader("Content-Length", str(len(body)))  # the body size
    connection.endheaders(body)  # send the request

    status = connection.getresponse().status  # the answer's status
    connection.close()  # free the connection

    assert status == 400  # no request of the page repeats one of these headers


def test_transpiler_server_answers_deeply_nested_json_with_400(
    http_server: TranspilerServer,
) -> None:
    """JSON nested deeper than Python recurses is an unreadable body, not a dropped connection."""
    depth = 100_000  # far beyond the recursion limit of the JSON decoder
    body = b"[" * depth + b"]" * depth  # valid JSON, under the size limit

    status = _raw_post(
        http_server, {"Content-Length": str(len(body))}, body
    )  # the decoder raises RecursionError

    assert status == 400  # answered as any other body the handler cannot read


def test_transpiler_server_closes_a_connection_that_stops_sending(
    http_server: TranspilerServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A client that declares more bytes than it sends does not hold a thread forever."""
    assert server_module._RequestHandler.timeout  # the server bounds its wait at all
    monkeypatch.setattr(
        server_module._RequestHandler, "timeout", 0.2
    )  # a short wait, so the test is fast
    request = (
        b"POST /api/transpile HTTP/1.1\r\n"
        + f"Host: 127.0.0.1:{http_server.server_port}\r\n".encode()
        + b"Content-Type: application/json\r\nContent-Length: 100\r\n\r\n{"
    )  # 100 bytes declared, one sent
    client = socket.create_connection(
        ("127.0.0.1", http_server.server_port), timeout=_TIMEOUT_SECONDS
    )  # a plain socket, to send less than declared
    client.sendall(request)  # then nothing more

    answer = client.recv(1024)  # returns once the server gives up on the body
    client.close()  # free the socket

    assert answer == b""  # the server closed the connection without an answer


def test_transpiler_server_rejects_a_body_over_the_size_limit_with_413(
    http_server: TranspilerServer,
) -> None:
    """A body larger than `MAX_BODY_BYTES` gets 413 from its declared size alone;
    one of exactly that size is still read."""
    too_large = str(MAX_BODY_BYTES + 1)  # one byte over the limit
    at_limit = b" " * MAX_BODY_BYTES  # white space only: read, but no JSON

    over_status = _raw_post(
        http_server, {"Content-Length": too_large}, b""
    )  # no body is sent, so an answer shows that the server did not wait for one
    limit_status = _raw_post(
        http_server, {"Content-Length": str(MAX_BODY_BYTES)}, at_limit
    )  # the largest body the server reads

    assert over_status == 413  # refused without reading
    assert limit_status == 400  # read in full, then rejected as not JSON


def _raising_transpile(*_: object) -> None:
    """Stands in for a pipeline that raises instead of reporting a failure."""
    raise RuntimeError("pipeline defect")  # no stage failure, a defect


def _resultless_transpile(*_: object) -> None:
    """Stands in for a pipeline that returns no result, so the page's view of it fails."""


@pytest.mark.parametrize(
    "broken_transpile, cause",
    [
        (_raising_transpile, "RuntimeError: pipeline defect"),  # the run raises
        (_resultless_transpile, "AttributeError"),  # the step after the run raises
    ],
)
def test_transpiler_server_answers_a_pipeline_defect_with_500(
    http_server: TranspilerServer,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    broken_transpile: Callable[..., None],
    cause: str,
) -> None:
    """An exception on the way to the result gets a 500 response; only the server log shows it."""
    monkeypatch.setattr(
        http_server.app, "transpile", broken_transpile
    )  # every run is defective

    response = _transpile(
        http_server, {"sql": "SELECT 1", "dataset": "movies"}
    )  # a valid request
    server_log = capsys.readouterr().err  # what the server wrote to stderr

    assert response.status == 500  # answered, not a dropped connection
    assert response.payload == b"internal error"  # no traceback reaches the client
    assert cause in server_log  # the log has the cause


def test_transpiler_server_get_serves_app_page(http_server: TranspilerServer) -> None:
    """GET / returns the rendered app page."""
    response = _request(http_server, "GET", "/")  # the root page

    assert response.status == 200  # served
    assert b"<title>SQL Transpiler</title>" in response.payload  # it is the app page


def test_transpiler_server_get_page_leaves_no_placeholder(page: str) -> None:
    """The app page has no `__NAME__` placeholder left over."""
    assert "<!DOCTYPE html>" in page  # the template survived rendering
    assert "STATUS_STEPS" in page  # the shared JS helpers were inlined
    assert "--pass-bg" in page  # the shared CSS theme variables were inlined
    assert not re.search(r"__[A-Z_]+__", page)  # every placeholder, not just named ones


def test_transpiler_server_get_page_has_a_status_cell_per_stage(page: str) -> None:
    """Every `st-<key>` id and every `data-stage` span names a stage key."""
    keys = {column.key for column in FORWARD_STAGE_COLUMNS.values()}  # stage keys
    stage_names = re.findall(r'data-stage="([^"]+)"', page)  # one per labelled span
    labelled = set(stage_names)  # without repeats

    for key in keys:  # every measured stage
        assert f'id="st-{key}"' in page  # has its status cell
    assert labelled  # the page labels stages at all
    assert labelled <= keys  # no span names an unknown stage


def test_transpiler_server_get_page_tags_its_elements_for_browser_tests(
    page: str,
) -> None:
    """Every element the page's script reads or fills carries a `data-testid`,
    the status cells under the same `status-<key>` name as in the report page."""
    body = page[page.index("<body>") :]  # the head holds only styles and scripts
    with_id = re.findall(r'<[a-z]+\b[^>]*\bid="[^"]+"[^>]*>', body)  # the tags with id
    untagged = [tag for tag in with_id if "data-testid=" not in tag]  # no test id
    keys = [column.key for column in FORWARD_STAGE_COLUMNS.values()]  # stage keys

    assert with_id  # the pattern found the elements, so the next line checks them
    assert untagged == []  # a browser test can select each of them
    for key in keys:  # every measured stage
        assert f'data-testid="status-{key}"' in page  # as the report page names it
    assert "optionSelect.dataset.testid = " in page  # the style selectors built by JS


def test_transpiler_server_get_page_inlines_the_dataset_catalog(page: str) -> None:
    """The app page embeds the dataset catalog for the selector."""
    catalog = _inlined_constant(page, "DATASETS")  # the catalog as the page holds it
    expected = [
        {"key": key, "has_data": definition.has_data}
        for key, definition in DATASETS.items()
    ]  # every registered dataset with its flag, in registry order

    assert catalog == expected  # the same entries in the same order


def test_transpiler_server_get_page_inlines_the_rendering_options(page: str) -> None:
    """The page embeds the options its selectors offer and the styles they start on."""
    options = _inlined_constant(page, "OPTIONS")  # what the selectors offer
    default_settings = _inlined_constant(page, "DEFAULT_SETTINGS")  # the start styles
    expected_options = Config.possible_styles()  # every option with all its styles
    expected_settings = Config().settings  # one default style per option

    assert options == expected_options  # a swap with the defaults would fail here
    assert default_settings == expected_settings  # and here


def test_transpiler_server_get_page_lists_the_pipeline_stages_in_order(
    page: str,
) -> None:
    """The status columns of the page are the six forward stages, in pipeline order."""
    steps = _inlined_constant(page, "STATUS_STEPS")  # the stages the page shows

    assert steps == [
        {"key": "parse_sql", "label": "SQL Parsing"},
        {"key": "optimize", "label": "SQL Optimization"},
        {"key": "parse_ir", "label": "IR Parsing"},
        {"key": "render", "label": "FQL Rendering"},
        {"key": "execute", "label": "FQL Execution"},
        {"key": "match", "label": "Result Match"},
    ]  # filled in from the stage table of the pipeline


def test_transpiler_server_answers_while_another_connection_is_idle(
    http_server: TranspilerServer,
) -> None:
    """A connection that sends no request does not block the requests of others."""
    address = ("127.0.0.1", http_server.server_port)  # where the server listens

    with socket.create_connection(address):  # connects first and sends nothing
        response = _request(http_server, "GET", "/")  # a request on a second connection

    assert response.status == 200  # answered; a single-threaded server times out


def test_transpiler_server_transpile_endpoint_returns_the_script_result(
    http_server: TranspilerServer,
) -> None:
    """POST /api/transpile returns the script result; the dataset cache survives across handler threads."""
    for _ in range(2):  # the second request reuses the dataset from another thread
        response = _transpile(
            http_server, {"sql": _SELECT_TITLES, "dataset": "movies"}
        )  # one transpile request
        result = json.loads(response.payload)  # the script result as JSON

        assert response.status == 200  # served
        assert result["statuses"]["match"] is True  # every stage passed
        assert result["error"] is None  # JSON null: the app shows no error


def test_transpiler_server_transpile_endpoint_accepts_a_configuration(
    http_server: TranspilerServer,
) -> None:
    """POST /api/transpile renders in the posted styles and rejects an unknown style or axis."""
    styled = _transpile(
        http_server,
        {
            "sql": _SELECT_TITLES,
            "dataset": "movies",
            "settings": {"operator_naming": "SYMBOLS", "call_chaining": "METHOD"},
        },
    )  # valid styles on valid axes
    unknown_style = _transpile(
        http_server,
        {
            "sql": _SELECT_TITLES,
            "dataset": "movies",
            "settings": {"operator_naming": "RUNES"},
        },
    )  # a style the axis does not have
    unknown_axis = _transpile(
        http_server,
        {
            "sql": _SELECT_TITLES,
            "dataset": "movies",
            "settings": {"no_such_option": "WORDS"},
        },
    )  # an axis Config does not have
    styled_result = json.loads(styled.payload)  # the result of the valid request

    assert styled.status == 200  # the valid configuration is accepted
    assert styled_result["fql"] == "dbf.title.π('title')"  # rendered as π
    assert unknown_style.status == 400  # rejected, not ignored
    assert unknown_axis.status == 400  # likewise


def test_transpiler_server_transpile_endpoint_gives_the_page_its_fields(
    http_server: TranspilerServer,
) -> None:
    """Statuses under their column keys, the FQL also pretty-printed; a script that
    stops before rendering has neither FQL."""
    passed = _transpile(
        http_server, {"sql": _SELECT_TITLES, "dataset": "movies"}
    )  # a query that passes every stage
    failed = _transpile(
        http_server, {"sql": "SELECT FROM", "dataset": "movies"}
    )  # a script sqlglot cannot read
    passed_result = json.loads(passed.payload)  # the page's view of the passing query
    failed_result = json.loads(failed.payload)  # the page's view of the failing script

    keys = [column.key for column in FORWARD_STAGE_COLUMNS.values()]  # in order
    assert list(passed_result["statuses"]) == keys  # one status per column key
    assert passed_result["fql_pretty"] == 'project(dbf.title, "title").result'  # black
    assert passed_result["fql"] == "project(dbf.title, 'title').result"  # as rendered
    assert failed_result["statuses"]["parse_sql"] is False  # the first stage failed
    assert failed_result["fql_pretty"] is None  # nothing to pretty-print
    assert failed_result["error"].startswith("ParseError")  # sqlglot's error
