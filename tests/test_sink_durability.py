"""Durability of pipeline output.

Regression tests for the bug where `Pipeline.run()` never flushed the sink:
file sinks are buffered, so the output file was still empty when the caller
read it right after the run.
"""

import json
import os
import tempfile

from cocapn_pipeline import FileSink, JSONLSink, FileTap, Pipeline, Sink


def _write_source(tmpdir, records):
    path = os.path.join(tmpdir, "source.jsonl")
    with open(path, "w", encoding="utf-8") as fh:
        for record in records:
            fh.write(json.dumps(record) + "\n")
    return path


def test_file_sink_output_is_readable_after_run():
    """The sink file must contain the records as soon as run() returns."""
    with tempfile.TemporaryDirectory() as tmpdir:
        source = _write_source(tmpdir, [{"id": "1"}, {"id": "2"}, {"id": "3"}])
        out = os.path.join(tmpdir, "out.jsonl")

        result = Pipeline(tap=FileTap(source), sink=FileSink(out)).run()

        assert result.count == 3
        assert result.errors == 0
        with open(out, encoding="utf-8") as fh:
            assert [json.loads(line) for line in fh] == [
                {"id": "1"},
                {"id": "2"},
                {"id": "3"},
            ]


def test_jsonl_sink_output_is_readable_after_run():
    with tempfile.TemporaryDirectory() as tmpdir:
        source = _write_source(tmpdir, [{"id": "a"}])
        out = os.path.join(tmpdir, "out.jsonl")

        Pipeline(tap=FileTap(source), sink=JSONLSink(out)).run()

        with open(out, encoding="utf-8") as fh:
            assert fh.read() == '{"id": "a"}\n'


def test_flush_does_not_close_the_sink():
    """flush() must leave the sink usable for further writes."""
    with tempfile.TemporaryDirectory() as tmpdir:
        source = _write_source(tmpdir, [{"id": "1"}])
        out = os.path.join(tmpdir, "out.jsonl")

        sink = FileSink(out)
        Pipeline(tap=FileTap(source), sink=sink).run()
        sink.write({"id": "2"})
        sink.flush()

        with open(out, encoding="utf-8") as fh:
            assert [json.loads(line) for line in fh] == [{"id": "1"}, {"id": "2"}]
        sink.close()


def test_pipeline_flushes_the_sink():
    """Pipeline.run() must call flush() on the sink exactly once."""
    flushed = []

    class RecordingSink(Sink):
        def __init__(self):
            self.records = []

        def write(self, record):
            self.records.append(record)

        def flush(self):
            flushed.append(True)

    with tempfile.TemporaryDirectory() as tmpdir:
        source = _write_source(tmpdir, [{"id": "1"}])
        sink = RecordingSink()
        Pipeline(tap=FileTap(source), sink=sink).run()

    assert flushed == [True]
    assert sink.records == [{"id": "1"}]


def test_sink_flush_is_a_noop_by_default():
    """The base Sink.flush() must exist and do nothing."""

    class BareSink(Sink):
        def write(self, record):
            pass

    BareSink().flush()
