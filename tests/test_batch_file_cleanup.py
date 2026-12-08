# Copyright (C) 2026 Meltano.

"""Tests for local batch file cleanup."""

from pathlib import Path
from unittest.mock import Mock

import pyarrow as pa
import pytest
from pyarrow import ipc

from target_snowflake.sinks import SnowflakeSink


@pytest.mark.parametrize("manifest_format", ["uri", "path"])
@pytest.mark.parametrize("copy_error", [None, RuntimeError("Copy failed")])
def test_jsonl_cleanup_depends_on_load_result(
    tmp_path: Path,
    copy_error: RuntimeError | None,
    manifest_format: str,
) -> None:
    """Keep the file available to retry after a failed load."""
    batch = tmp_path / "batch #1%.jsonl"
    batch.write_text('{"id":1}\n')
    sink = Mock(config={"clean_up_batch_files": True}, key_properties=[])
    sink.connector.copy_from_stage.side_effect = copy_error
    sink._clean_up_loaded_batch_files.side_effect = (  # noqa: SLF001
        lambda files: SnowflakeSink._clean_up_loaded_batch_files(sink, files)  # noqa: SLF001
    )
    manifest_entry = batch.as_uri() if manifest_format == "uri" else str(batch)
    if copy_error is None:
        SnowflakeSink.insert_batch_files_via_internal_stage(sink, "table", [manifest_entry])
        assert not batch.exists()
    else:
        with pytest.raises(RuntimeError, match="Copy failed"):
            SnowflakeSink.insert_batch_files_via_internal_stage(sink, "table", [manifest_entry])
        assert batch.exists()
    sink.connector.remove_staged_files.assert_called_once()


def test_failed_arrow_load_keeps_source_file(tmp_path: Path) -> None:
    """Do not consume an Arrow input while preparing its Parquet derivative."""
    batch = tmp_path / "batch.arrow"
    table = pa.table({"id": [1]})
    with ipc.new_file(batch, table.schema) as writer:
        writer.write_table(table)
    sink = Mock(config={"clean_up_batch_files": True}, stream_name="test")
    sink.insert_batch_files_via_internal_stage.side_effect = RuntimeError("Copy failed")

    with pytest.raises(RuntimeError, match="Copy failed"):
        SnowflakeSink._process_arrow_batch_files(sink, [batch.as_uri()])  # noqa: SLF001

    assert batch.exists()


def test_stage_cleanup_does_not_mask_load_error(tmp_path: Path) -> None:
    """Keep the original failure if cleaning the stage also fails."""
    batch = tmp_path / "batch.jsonl"
    batch.write_text('{"id":1}\n')
    sink = Mock(config={"clean_up_batch_files": True}, key_properties=[])
    sink.connector.copy_from_stage.side_effect = RuntimeError("Copy failed")
    sink.connector.remove_staged_files.side_effect = OSError("Stage cleanup failed")

    with pytest.raises(RuntimeError, match="Copy failed"):
        SnowflakeSink.insert_batch_files_via_internal_stage(
            sink,
            "table",
            [batch.as_uri()],
        )

    assert batch.exists()
    sink.logger.exception.assert_called_once()
