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

"""A local web app that transpiles and runs SQL on a selected dataset."""

import json
import threading
from dataclasses import asdict, dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from benchmarks.datasets.registry import DATASETS, LiveDatasets
from benchmarks.tools.pipeline.results import ScriptResult
from benchmarks.tools.pipeline.run import run_live_script
from benchmarks.tools.pipeline.stages import FORWARD_STAGE_COLUMNS
from benchmarks.tools.render.config import Config
from benchmarks.tools.shared.code_language import CodeLanguage
from benchmarks.tools.shared.page import render_page, script_json

_APP_TEMPLATE = Path(__file__).parent / "index.html"
# the largest request body the server reads: far more than a script typed by hand
MAX_BODY_BYTES = 1024 * 1024
# how long the server waits for the next bytes of a request
READ_TIMEOUT_SECONDS = 30
# the headers the server decides by; a request of the page sends each at most once
_CHECKED_HEADERS = ("Host", "Origin", "Content-Type", "Content-Length")


class TranspilerApp:
    """The transpilation service behind the HTTP endpoints. It runs scripts on
    `live`, which its creator builds from `DATASETS` and closes. Datasets are not
    thread-safe, so opens and pipeline runs are serialized by a lock."""

    def __init__(self, live: LiveDatasets) -> None:
        self._live = live
        self._run_lock = threading.Lock()

    def transpile(
        self, sql: str, dataset_key: str, config: Config = Config()
    ) -> ScriptResult:
        """Run `sql` on the dataset of `dataset_key`; a failure is part of the
        result. Raises `KeyError` for a key outside `DATASETS`."""
        with self._run_lock:
            return run_live_script(self._live, dataset_key, sql, config)


@dataclass(frozen=True)
class _PageResult:
    """A script result as the page reads it: statuses under their column keys, and
    the FQL also pretty-printed."""

    statuses: dict[str, bool | None]
    optimized_sql: str | None
    fql: str | None
    fql_pretty: str | None
    sql_result: str | None
    fql_result: str | None
    error: str | None

    @classmethod
    def of(cls, result: ScriptResult) -> "_PageResult":
        """The page's view of `result`."""
        statuses = result.statuses
        column_statuses = {
            column.key: statuses[stage]
            for stage, column in FORWARD_STAGE_COLUMNS.items()
        }
        fql = result.fql
        fql_pretty = None if fql is None else CodeLanguage.PYTHON.pretty(fql)
        return cls(
            statuses=column_statuses,
            optimized_sql=result.optimized_sql,
            fql=fql,
            fql_pretty=fql_pretty,
            sql_result=result.sql_result,
            fql_result=result.fql_result,
            error=result.error,
        )


@dataclass(frozen=True)
class _CatalogEntry:
    """A registered dataset as the selector of the page reads it."""

    key: str
    has_data: bool


def _index_html() -> str:
    """The app page with the dataset catalog and the render options inlined."""
    entries = [
        _CatalogEntry(key, definition.has_data) for key, definition in DATASETS.items()
    ]
    catalog = [asdict(entry) for entry in entries]
    catalog_json = script_json(catalog)
    options = Config.possible_styles()
    options_json = script_json(options)
    default_settings = Config().settings
    default_settings_json = script_json(default_settings)
    stage_columns = list(FORWARD_STAGE_COLUMNS.values())
    return render_page(
        _APP_TEMPLATE,
        stage_columns,
        DATASETS_JSON=catalog_json,
        OPTIONS_JSON=options_json,
        DEFAULT_SETTINGS_JSON=default_settings_json,
    )


class _RequestHandler(BaseHTTPRequestHandler):
    """Serves the app page and the transpile endpoint of a `TranspilerServer`."""

    server: "TranspilerServer"
    # a client that stops sending frees its thread after this wait
    timeout = READ_TIMEOUT_SECONDS

    def do_GET(self) -> None:
        """Answer `/` with the app page, any other path with status 404. A request
        under a foreign `Host` gets status 403, one that repeats a checked header
        status 400."""
        if self._repeats_a_checked_header():
            self._send(400, "text/plain", "repeated header")
            return

        if self._is_foreign():
            self._send(403, "text/plain", "forbidden")
            return

        if self.path != "/":
            self._send(404, "text/plain", "not found")
            return

        html = _index_html()
        self._send(200, "text/html; charset=utf-8", html)

    def do_POST(self) -> None:
        """Answer `/api/transpile` with the script result as the page reads it.
        A request that does not come from the page of this server gets status
        403, a body over `MAX_BODY_BYTES` status 413, a request the handler cannot
        read status 400, a defect of the pipeline status 500."""
        if self._repeats_a_checked_header():
            self._send(400, "text/plain", "repeated header")
            return

        if self._is_foreign():
            self._send(403, "text/plain", "forbidden")
            return

        if self.path != "/api/transpile":
            self._send(404, "text/plain", "not found")
            return

        # any site may send a form or plain text without asking; JSON needs a
        # preflight, which this server does not answer
        if self.headers.get_content_type() != "application/json":
            self._send(403, "text/plain", "expected Content-Type application/json")
            return

        try:
            declared_length = int(self.headers["Content-Length"])
        except (TypeError, ValueError):
            # no size, or one that is no number
            self._send(400, "text/plain", "expected a Content-Length")
            return

        if declared_length > MAX_BODY_BYTES:
            # refused by its declared size, so the body is never read into memory
            self._send(413, "text/plain", f"body over {MAX_BODY_BYTES} bytes")
            return

        try:
            # a negative size makes read() wait for the end of the stream
            length = max(declared_length, 0)
            body = self.rfile.read(length)
            request = json.loads(body)
            sql = request["sql"].strip()
            dataset_key = str(request["dataset"])
            settings = request.get("settings", {})
            config = Config.from_settings(settings)
        except (TypeError, KeyError, ValueError, AttributeError, RecursionError):
            # parameters wrong or missing, settings naming an option or a style that
            # does not exist, or JSON nested deeper than the decoder recurses
            self._send(
                400, "text/plain", 'expected JSON body {"sql", "dataset", "settings"?}'
            )
            return

        if not sql or dataset_key not in DATASETS:
            self._send(400, "text/plain", "empty sql or unknown dataset")
            return

        try:
            result = self.server.app.transpile(sql, dataset_key, config)
            page_result = _PageResult.of(result)
            fields = asdict(page_result)
            payload = json.dumps(fields)
        except Exception:
            # a script failure is part of the result, so an exception here is a defect
            self.server.handle_error(self.request, self.client_address)
            self._send(500, "text/plain", "internal error")
            return

        self._send(200, "application/json; charset=utf-8", payload)

    def _repeats_a_checked_header(self) -> bool:
        """Whether a header the checks below read is sent more than once: they read
        its first value only, so a second one would pass unseen."""
        return any(len(self.headers.get_all(name, [])) > 1 for name in _CHECKED_HEADERS)

    def _is_foreign(self) -> bool:
        """Whether the request names another server (`Host`, as after DNS
        rebinding) or comes from the page of another site (`Origin`)."""
        port = self.server.server_port
        own_hosts = {f"127.0.0.1:{port}", f"localhost:{port}"}
        # a host name is case-insensitive, and spaces around the value do not count
        host = (self.headers["Host"] or "").strip().lower()
        if host not in own_hosts:
            return True

        origin = self.headers["Origin"]
        own_origins = {f"http://{host}" for host in own_hosts}
        return origin is not None and origin not in own_origins

    def _send(self, status: int, content_type: str, body: str) -> None:
        """Send `body` as the complete response."""
        payload = body.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format: str, *args: object) -> None:
        """Silence the per-request stderr log; live typing would flood it."""


class TranspilerServer(ThreadingHTTPServer):
    """Threaded so an idle or slow connection (e.g. a port health check that
    never sends a request) cannot block the app; `TranspilerApp` serializes
    the actual pipeline runs."""

    daemon_threads = True

    def __init__(self, address: tuple[str, int], app: TranspilerApp) -> None:
        super().__init__(address, _RequestHandler)
        self.app = app


def main() -> None:  # pragma: no cover: the interactive entry point
    """Serve the app on `127.0.0.1:8000` until Ctrl-C."""
    live = LiveDatasets(DATASETS)
    app = TranspilerApp(live)
    server = TranspilerServer(("127.0.0.1", 8000), app)
    print(f"SQL transpiler app: http://127.0.0.1:{server.server_port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("SQL transpiler app: stopped")
    finally:
        server.server_close()
        live.close()


if __name__ == "__main__":
    main()
