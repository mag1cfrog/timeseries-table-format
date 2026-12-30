"""Run against an isolated S3 prefix with TTF_S3_TEST_ROOT=s3://bucket/tests."""

import multiprocessing
import os
import time
from datetime import datetime, timezone
from uuid import uuid4

import pyarrow as pa
import pytest

import timeseries_table_format as ttf


@pytest.fixture
def root():
    base = os.getenv("TTF_S3_TEST_ROOT")
    if not base:
        pytest.skip("requires a disposable TTF_S3_TEST_ROOT prefix")
    assert base.startswith("s3://")
    return f"{base.rstrip('/')}/{uuid4()}"


def create(root):
    return ttf.TimeSeriesTable.create(
        table_root=root,
        index_column="tick",
        index_type="uint64",
        index_granularity=1,
        entity_columns=["k"],
    )


def batch(ticks):
    return pa.table(
        {
            "tick": pa.array(ticks, type=pa.uint64()),
            "k": ["x" if i % 2 else "y" for i in ticks],
            "v": [10 * i for i in ticks],
        }
    )


def rows(root):
    session = ttf.Session()
    session.register_tstable("events", root)
    return session.sql("select tick, k, v from events order by tick").to_pydict()


def test_read_only_s3_copy_rejects_writes_before_arrow_export(tmp_path, monkeypatch):
    import threading
    from functools import partial
    from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

    # Serve an unmodified local table, including its decimal CURRENT, over
    # loopback. No S3 account or external service is needed for read-only GETs.
    local = create(str(tmp_path / "bucket" / "copy"))
    local.append(batch([1]))
    for name in list(os.environ):
        if name.startswith("AWS_"):
            monkeypatch.delenv(name)
    monkeypatch.setenv("AWS_ALLOW_HTTP", "true")
    monkeypatch.setenv("AWS_SKIP_SIGNATURE", "true")
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    handler = partial(SimpleHTTPRequestHandler, directory=str(tmp_path))
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        monkeypatch.setenv("AWS_ENDPOINT", f"http://127.0.0.1:{server.server_port}")
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            table = ttf.TimeSeriesTable.open("s3://bucket/copy")
        finally:
            server.shutdown()
            thread.join()

    class Uninspected:
        calls = 0

        def __arrow_c_stream__(self):
            self.calls += 1
            raise AssertionError("read-only table must not request the stream")

    source = Uninspected()
    with pytest.raises(ttf.StorageError, match="read-only"):
        table.append(source)
    with pytest.raises(ttf.StorageError, match="read-only"):
        table.update_rows(source, columns=["v"], expected_version=table.version())
    with pytest.raises(ttf.StorageError, match="read-only"):
        table.replace_range(
            source, start=1, end=2, entity={"k": "x"}, expected_version=table.version()
        )
    with pytest.raises(ttf.StorageError, match="read-only"):
        table.delete_range(
            start=1, end=2, entity={"k": "x"}, expected_version=table.version()
        )
    assert source.calls == 0
    assert table.version() == local.version()


def test_s3_rewrite_and_vacuum(root):
    table = create(root)
    table.append(batch([1, 2, 3, 4]))
    table.optimize_sorted()
    old = ttf.TimeSeriesTable.open(root)
    table.append(batch([1]).set_column(2, "v", pa.array([11])), on_existing="keep_new")
    with pytest.raises(ttf.ConflictError):
        old.append(batch([5]))
    table.update_rows(
        batch([2]).set_column(2, "v", pa.array([22])),
        columns=["v"],
        expected_version=table.version(),
    )
    expected = batch([1, 2, 3, 4]).to_pydict()
    expected["v"] = [11, 22, 30, 40]
    assert rows(root) == expected
    table.optimize()
    table.append(batch([5, 6]))
    table.optimize()
    table.compact()
    table.add_columns(pa.schema([("note", pa.string())]))
    expected["tick"].extend([5, 6])
    expected["k"].extend(["x", "y"])
    expected["v"].extend([50, 60])
    assert rows(root) == expected
    cutoff = datetime.now(timezone.utc)
    preview = table.vacuum(cutoff)
    assert preview.removable_files > 0
    applied = table.vacuum(cutoff, apply=True)
    assert applied.deleted_files == preview.removable_files
    assert table.vacuum(cutoff, apply=True).deleted_files == 0
    assert rows(root) == expected
    current = ttf.TimeSeriesTable.open(root)
    assert [entry.version for entry in current.history()] == list(
        range(table.version(), 0, -1)
    )


def _append(root, barrier, queue, tick, retries):
    table = ttf.TimeSeriesTable.open(root)
    source = batch([tick])
    barrier.wait(timeout=60)
    try:
        table.append(source, commit_retries=retries)
        queue.put((tick, table.version()))
    except ttf.ConflictError:
        queue.put((tick, None))


@pytest.mark.parametrize("retries", [0, 5])
def test_s3_concurrent_appends(root, retries):
    create(root).append(batch([1]))
    ctx = multiprocessing.get_context("spawn")
    count = 4
    barrier = ctx.Barrier(count)
    queue = ctx.Queue()
    writers = [
        ctx.Process(target=_append, args=(root, barrier, queue, tick, retries))
        for tick in range(2, count + 2)
    ]
    try:
        for p in writers:
            p.start()
        for p in writers:
            p.join(timeout=90)
            assert p.exitcode == 0
        results = [queue.get(timeout=10) for _ in writers]
    finally:
        for p in writers:
            if p.is_alive():
                p.kill()
                p.join()
    committed = [(v, tick) for tick, v in results if v is not None]
    wins = count if retries else 1
    assert sorted(v for v, _ in committed) == list(range(3, 3 + wins))
    assert rows(root) == batch(sorted([1] + [t for _, t in committed])).to_pydict()


def test_s3_multipart_round_trip(root):
    table = create(root)
    src = batch([1, 2]).append_column(
        "payload", pa.array([os.urandom(5 * 1024 * 1024) for _ in range(2)])
    )
    table.append(src)
    session = ttf.Session()
    session.register_tstable("events", root)
    assert (
        session.sql("select * from events order by tick").to_pydict() == src.to_pydict()
    )


def _paused_writer(root, endpoint, outcome, fault):
    for name in ("AWS_ENDPOINT", "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3"):
        os.environ[name] = endpoint
    try:
        if fault == "create":
            table = create(root)
        else:
            table = ttf.TimeSeriesTable.open(root)
            if fault == "vacuum_loses":
                table.vacuum(datetime.now(timezone.utc), apply=True)
            else:
                table.append(
                    batch([2]), commit_retries=1 if fault == "retry_fenced" else 0
                )
        outcome.put(table.version())
    except ttf.ConflictError as exc:
        if fault == "vacuum":
            assert exc.expected == exc.found == 2
            assert "vacuum" in str(exc) and "restart" in str(exc)
        outcome.put("conflict")
    except ttf.TimeseriesTableError as exc:
        if fault == "uncertain" and "ambiguous" in str(exc):
            outcome.put("uncertain")
        elif fault == "retry_fenced" and "vacuum fenced staged append" in str(exc):
            outcome.put("restart append")
        elif fault == "vacuum_loses" and isinstance(exc, ttf.StorageError):
            outcome.put("stale vacuum")
        else:
            raise


def vacuum_staged_append(table):
    # The paused writer owns the only unpublished data file. S3 can report
    # a modification time slightly ahead of the local clock.
    preview = table.vacuum(datetime.now(timezone.utc))
    (staged,) = [
        a
        for a in preview.artifacts
        if a.path.endswith(".parquet") and a.reason != "referenced_by_commit"
    ]
    delay = (staged.modified_at - datetime.now(timezone.utc)).total_seconds()
    if delay >= 0:
        assert delay < 5, "S3 timestamp too far ahead of the test clock"
        time.sleep(delay + 0.001)
    report = table.vacuum(datetime.now(timezone.utc), apply=True)
    assert any(
        a.path == staged.path and a.disposition == "deleted" for a in report.artifacts
    )


@pytest.mark.parametrize(
    "fault",
    [
        "kill_before",
        "kill_after",
        "lost_reply",
        "vacuum",
        "vacuum_loses",
        "retry_fenced",
        "create",
        "uncertain",
    ],
)
def test_s3_publication_interruption(root, fault):
    """Pause one real writer at the HTTP boundary of its conditional PUT."""
    import threading
    from http.client import HTTPConnection
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from urllib.parse import urlsplit

    target = urlsplit(
        os.getenv("AWS_ENDPOINT_URL_S3") or os.getenv("AWS_ENDPOINT") or ""
    )
    if target.scheme != "http" or target.hostname != "127.0.0.1" or not target.port:
        pytest.skip("requires a loopback HTTP S3 test server")
    if fault != "create":
        create(root).append(batch([1]))
    reached = threading.Event()
    resume = threading.Event()
    port = target.port

    class Forward(BaseHTTPRequestHandler):
        def forward(self):
            data = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            if reached.is_set() and fault == "uncertain" and self.command == "GET":
                self.send_error(403)
                return
            condition = "If-None-Match" if fault == "create" else "If-Match"
            publish = (
                self.command == "PUT"
                and self.path.endswith("/_timeseries_log/CURRENT")
                and condition in self.headers
                and not reached.is_set()
            )
            if publish and fault in (
                "kill_before",
                "vacuum",
                "create",
                "vacuum_loses",
                "retry_fenced",
            ):
                reached.set()
                if not resume.wait(30) or fault == "kill_before":
                    return
            conn = HTTPConnection("127.0.0.1", port, timeout=15)
            try:
                conn.request(
                    self.command, self.path, body=data, headers=dict(self.headers)
                )
                response = conn.getresponse()
                payload = response.read()
                if publish and fault in ("kill_after", "lost_reply", "uncertain"):
                    assert response.status == 200
                    reached.set()
                    resume.wait(30)
                    # Lose the real response. The client's repeated conditional
                    # PUT can now fail because the first one actually committed.
                    return
                self.send_response_only(response.status)
                for k, v in response.getheaders():
                    if k.lower() not in ("connection", "transfer-encoding"):
                        self.send_header(k, v)
                self.end_headers()
                self.wfile.write(payload)
            finally:
                conn.close()

        do_GET = do_PUT = do_HEAD = forward

    with ThreadingHTTPServer(("127.0.0.1", 0), Forward) as server:
        endpoint = f"http://127.0.0.1:{server.server_port}"
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        ctx = multiprocessing.get_context("spawn")
        outcome = ctx.Queue()
        writer = ctx.Process(
            target=_paused_writer, args=(root, endpoint, outcome, fault)
        )
        writer.start()
        try:
            assert reached.wait(30)
            if fault.startswith("kill"):
                writer.kill()
                writer.join(timeout=10)
            if fault == "create":
                create(root).append(batch([3]))
            elif fault == "vacuum":
                vacuum_staged_append(ttf.TimeSeriesTable.open(root))
            else:
                winner = ttf.TimeSeriesTable.open(root)
                winner.append(batch([3]))
                if fault == "retry_fenced":
                    # The loser could ordinarily reuse its data file on retry.
                    # Vacuum has now removed it and invalidated the old epoch.
                    vacuum_staged_append(winner)
            resume.set()
            writer.join(timeout=40)
            if not fault.startswith("kill"):
                assert writer.exitcode == 0
                assert (
                    outcome.get(timeout=10)
                    == {
                        "lost_reply": 3,
                        "vacuum": "conflict",
                        "create": "conflict",
                        "uncertain": "uncertain",
                        "vacuum_loses": "stale vacuum",
                        "retry_fenced": "restart append",
                    }[fault]
                )
            expected = {
                "kill_before": [1, 3],
                "kill_after": [1, 2, 3],
                "lost_reply": [1, 2, 3],
                "vacuum": [1],
                "create": [3],
                "uncertain": [1, 2, 3],
                "vacuum_loses": [1, 3],
                "retry_fenced": [1, 3],
            }[fault]
            current = ttf.TimeSeriesTable.open(root)
            current.vacuum(datetime.now(timezone.utc), apply=True)
            assert rows(root) == batch(expected).to_pydict()
            assert len(current.history()) == len(expected) + 1
        finally:
            resume.set()
            if writer.is_alive():
                writer.kill()
                writer.join()
            server.shutdown()
            thread.join()


def test_query_retained_s3_versions_after_revisions(root):
    table = create(root)
    table.append(batch([1, 2]))
    old = ttf.TimeSeriesTable.open(root, version=2)
    table.append(batch([2, 3]), on_existing="keep_new")
    table.optimize()
    session = ttf.Session()
    session.register_tstable("initial", old.root(), version=old.version())
    session.register_tstable("revised", root, version=3)
    assert session.sql("select tick from initial order by tick").to_pydict() == {
        "tick": [1, 2]
    }
    assert session.sql("select tick from revised order by tick").to_pydict() == {
        "tick": [1, 2, 3]
    }
    assert [entry.version for entry in old.history()] == [2, 1]
    table.vacuum(datetime.now(timezone.utc), apply=True)
    with pytest.raises(ttf.SnapshotExpiredError):
        session.sql("select * from initial")
