#!/usr/bin/env python3
"""
Unit and Integration Tests for Data Pipeline.
"""

import json
import pytest
import asyncio
from pathlib import Path
from dataclasses import asdict
import aiohttp
from data_pipeline import (
    DataPipeline,
    DataSourceFetcher,
    SourceConfig,
    SourceType,
    NormalizedRecord,
    normalize_timestamp,
    normalize_level,
    load_config
)


def test_normalize_timestamp():
    """Test timestamp normalization helper."""
    ts1 = normalize_timestamp("2026-02-26T03:40:00")
    assert "2026-02-26T03:40:00" in ts1

    ts2 = normalize_timestamp("2026-02-01")
    assert ts2.startswith("2026-02-01")

    ts3 = normalize_timestamp(1708918800)
    assert ts3.startswith("2024")

    ts4 = normalize_timestamp(None)
    assert ts4 is not None


def test_normalize_level():
    """Test log level normalization helper."""
    assert normalize_level("ERROR") == "ERROR"
    assert normalize_level("failed") == "ERROR"
    assert normalize_level("warning") == "WARNING"
    assert normalize_level("active") == "INFO"
    assert normalize_level(None) == "INFO"


def test_fetcher_local_file_json(tmp_path):
    """Test fetching from local JSON file."""
    async def run():
        sample_data = [
            {"id": 1, "name": "Item 1", "value": 100, "timestamp": "2026-01-01", "status": "active"},
            {"id": 2, "name": "Item 2", "value": 200, "timestamp": "2026-01-02", "status": "inactive"}
        ]
        file_path = tmp_path / "test.json"
        file_path.write_text(json.dumps(sample_data), encoding='utf-8')

        config = SourceConfig(
            id="local_json_test",
            name="Local JSON Test",
            type="local_file",
            url=f"file://{file_path}"
        )

        async with aiohttp.ClientSession() as session:
            fetcher = DataSourceFetcher(session, config)
            result = await fetcher.fetch()

            assert result.status == "success"
            assert result.records_count == 2
            assert len(result.records) == 2
            assert result.records[0].id == "1"
            assert result.records[0].level == "INFO"

    asyncio.run(run())


def test_fetcher_local_file_csv(tmp_path):
    """Test fetching from local CSV file."""
    async def run():
        csv_content = "id,name,value,timestamp,status\n10,CSV 1,500,2026-02-01,complete\n11,CSV 2,600,2026-02-02,pending\n"
        file_path = tmp_path / "test.csv"
        file_path.write_text(csv_content, encoding='utf-8')

        config = SourceConfig(
            id="local_csv_test",
            name="Local CSV Test",
            type="local_file",
            url=f"file://{file_path}"
        )

        async with aiohttp.ClientSession() as session:
            fetcher = DataSourceFetcher(session, config)
            result = await fetcher.fetch()

            assert result.status == "success"
            assert result.records_count == 2
            assert result.records[0].id == "10"

    asyncio.run(run())


def test_fetcher_retry_on_failure():
    """Test fetcher retry logic upon failure."""
    async def run():
        config = SourceConfig(
            id="bad_api",
            name="Failing API",
            type="rest_api",
            url="http://invalid-non-existent-url-domain-999.com/data",
            timeout=1,
            retries=2,
            retry_delay=0
        )

        async with aiohttp.ClientSession() as session:
            fetcher = DataSourceFetcher(session, config)
            result = await fetcher.fetch()

            assert result.status == "failed"
            assert result.retries == 2
            assert result.error is not None

    asyncio.run(run())


def test_pipeline_integration(tmp_path):
    """Integration test for full DataPipeline execution."""
    async def run():
        sample_json = [
            {"id": "A1", "name": "Event A", "timestamp": "2026-02-10T10:00:00", "level": "INFO"},
            {"id": "A2", "name": "Event B", "timestamp": "2026-02-05T10:00:00", "level": "WARN"}
        ]
        sample_csv = "id,name,timestamp,level\nB1,Event C,2026-02-01T10:00:00,ERROR\n"

        json_file = tmp_path / "source1.json"
        csv_file = tmp_path / "source2.csv"
        json_file.write_text(json.dumps(sample_json), encoding='utf-8')
        csv_file.write_text(sample_csv, encoding='utf-8')

        sources = [
            SourceConfig(id="s1", name="Source 1", type="local_file", url=f"file://{json_file}"),
            SourceConfig(id="s2", name="Source 2", type="local_file", url=f"file://{csv_file}"),
            SourceConfig(id="s3_bad", name="Failing Source", type="rest_api", url="http://invalid.url.domain", timeout=1, retries=1, retry_delay=0)
        ]

        output_dir = tmp_path / "output"
        pipeline = DataPipeline(sources, str(output_dir))

        result1 = await pipeline.run(deduplicate=True, incremental=True)

        assert result1.total_records == 3
        assert result1.unique_records == 3
        assert result1.duplicates_removed == 0
        assert result1.total_duration_seconds < 15

        merged_file = output_dir / "merged_data.json"
        summary_file = output_dir / "summary.json"
        state_file = output_dir / "last_state.json"

        assert merged_file.exists()
        assert summary_file.exists()
        assert state_file.exists()

        merged_content = json.loads(merged_file.read_text(encoding='utf-8'))
        data = merged_content['data']

        timestamps = [r['timestamp'] for r in data]
        assert timestamps == sorted(timestamps)
        assert data[0]['id'] == "B1"  # 2026-02-01 is earliest

        result2 = await pipeline.run(deduplicate=True, incremental=True)
        assert result2.total_records == 3
        assert result2.unique_records == 0
        assert result2.duplicates_removed == 3

    asyncio.run(run())


def test_pipeline_with_test_config():
    """Run pipeline against official test_config.json."""
    async def run():
        config_path = "test_config/test_config.json"
        output_dir = "test_output_pytest"

        sources = load_config(config_path)
        pipeline = DataPipeline(sources, output_dir)

        result = await pipeline.run(deduplicate=False, incremental=False)

        assert result.total_records >= 1000
        assert result.total_duration_seconds < 15.0

        out_path = Path(output_dir)
        if out_path.exists():
            for f in out_path.glob("*"):
                f.unlink()
            out_path.rmdir()

    asyncio.run(run())
