#!/usr/bin/env python3
"""
Multi-Source Data Aggregation & Normalization Pipeline
Bounty: https://github.com/Mint-Claw/fleet-tools/issues/3
Budget: $15 USDC or BTC | Deadline: March 5, 2026
Difficulty: Advanced

Features:
- Concurrent async fetching from 5+ source types (REST API, CSV URL, WebSocket, GraphQL, local files)
- Field normalization to common schema (id, source, timestamp, level, data, raw_hash)
- Per-source timeout/failure handling with retry logic
- Sorted JSON output + summary statistics
- Support for 1000+ records in <15 seconds
- Bonus: Incremental updates, Deduplication by record hash
"""

import os
import sys
import json
import csv
import asyncio
import aiohttp
import hashlib
from pathlib import Path
from datetime import datetime
from typing import Dict, List, Any, Optional, Union
from dataclasses import dataclass, asdict
from enum import Enum
import websockets


class SourceType(Enum):
    REST_API = "rest_api"
    CSV_URL = "csv_url"
    WEBSOCKET = "websocket"
    GRAPHQL = "graphql"
    LOCAL_FILE = "local_file"


@dataclass
class SourceConfig:
    """Configuration for a data source."""
    id: str
    name: str
    type: str
    url: str
    timeout: int = 30
    retries: int = 2
    retry_delay: int = 2
    headers: Optional[Dict[str, str]] = None
    query: Optional[str] = None  # For GraphQL or WebSocket initial payload
    fields_mapping: Optional[Dict[str, str]] = None


@dataclass
class NormalizedRecord:
    """A normalized data record conforming to common schema."""
    id: str
    source: str
    timestamp: str
    level: str
    data: Dict[str, Any]
    raw_hash: str


@dataclass
class FetchResult:
    """Result of fetching from a single source."""
    source_id: str
    source_name: str
    source_type: str
    status: str  # success, failed, timeout
    records_count: int
    records: List[NormalizedRecord]
    error: Optional[str] = None
    duration_seconds: float = 0.0
    retries: int = 0


@dataclass
class PipelineResult:
    """Final pipeline execution result."""
    start_time: str
    end_time: str
    total_duration_seconds: float
    sources: List[FetchResult]
    total_records: int
    unique_records: int
    duplicates_removed: int
    summary: Dict[str, Any]


def normalize_timestamp(val: Any) -> str:
    """Normalize arbitrary timestamp input into a valid ISO 8601 string."""
    if val is None:
        return datetime.now().isoformat()

    if isinstance(val, (int, float)):
        # Check if Unix epoch timestamp in seconds or milliseconds
        if 100000000 <= val <= 20000000000:
            try:
                return datetime.fromtimestamp(val).isoformat()
            except Exception:
                pass
        elif 100000000000 <= val <= 20000000000000:  # milliseconds
            try:
                return datetime.fromtimestamp(val / 1000.0).isoformat()
            except Exception:
                pass
        return datetime.now().isoformat()

    val_str = str(val).strip()
    if not val_str:
        return datetime.now().isoformat()

    # Try standard string date formats
    for fmt in (
        "%Y-%m-%dT%H:%M:%S.%f%z",
        "%Y-%m-%dT%H:%M:%S%z",
        "%Y-%m-%dT%H:%M:%S.%f",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M:%S.%f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d",
    ):
        try:
            dt = datetime.strptime(val_str, fmt)
            return dt.isoformat()
        except ValueError:
            pass

    try:
        dt = datetime.fromisoformat(val_str.replace("Z", "+00:00"))
        return dt.isoformat()
    except Exception:
        pass

    return datetime.now().isoformat()


def normalize_level(val: Any) -> str:
    """Normalize log level or status string."""
    if not val:
        return "INFO"
    s = str(val).upper().strip()
    if "ERR" in s or "FAIL" in s:
        return "ERROR"
    elif "WARN" in s:
        return "WARNING"
    elif "DEBUG" in s:
        return "DEBUG"
    elif "TRACE" in s:
        return "TRACE"
    elif "CRIT" in s or "FATAL" in s:
        return "CRITICAL"
    elif "INFO" in s or "ACTIVE" in s or "OK" in s or "SUCCESS" in s or "COMPLETE" in s:
        return "INFO"
    return s if len(s) <= 10 else "INFO"


class DataSourceFetcher:
    """Fetch data from various source types."""

    COMMON_FIELDS = ['id', 'name', 'value', 'timestamp', 'status', 'level']

    def __init__(self, session: aiohttp.ClientSession, config: SourceConfig):
        self.session = session
        self.config = config

    async def fetch(self) -> FetchResult:
        """Fetch data from the configured source with timeout and retry handling."""
        start_time = datetime.now()
        retries_left = self.config.retries
        last_error = None

        while retries_left >= 0:
            try:
                source_type = SourceType(self.config.type.lower())

                if source_type == SourceType.REST_API:
                    records = await self._fetch_rest()
                elif source_type == SourceType.CSV_URL:
                    records = await self._fetch_csv()
                elif source_type == SourceType.WEBSOCKET:
                    records = await self._fetch_websocket()
                elif source_type == SourceType.GRAPHQL:
                    records = await self._fetch_graphql()
                elif source_type == SourceType.LOCAL_FILE:
                    records = await self._fetch_local_file()
                else:
                    raise ValueError(f"Unknown source type: {self.config.type}")

                end_time = datetime.now()

                return FetchResult(
                    source_id=self.config.id,
                    source_name=self.config.name,
                    source_type=self.config.type,
                    status="success",
                    records_count=len(records),
                    records=records,
                    duration_seconds=(end_time - start_time).total_seconds(),
                    retries=self.config.retries - retries_left
                )

            except asyncio.TimeoutError:
                last_error = f"Timeout after {self.config.timeout}s"
                print(f"[{self.config.name}] Timeout, retries left: {retries_left}")

            except Exception as e:
                last_error = str(e)
                print(f"[{self.config.name}] Error: {e}, retries left: {retries_left}")

            retries_left -= 1
            if retries_left >= 0:
                await asyncio.sleep(self.config.retry_delay * (self.config.retries - retries_left))

        end_time = datetime.now()
        return FetchResult(
            source_id=self.config.id,
            source_name=self.config.name,
            source_type=self.config.type,
            status="failed",
            records_count=0,
            records=[],
            error=last_error,
            duration_seconds=(end_time - start_time).total_seconds(),
            retries=self.config.retries
        )

    async def _fetch_rest(self) -> List[NormalizedRecord]:
        """Fetch from REST API."""
        async with self.session.get(
            self.config.url,
            headers=self.config.headers,
            timeout=aiohttp.ClientTimeout(total=self.config.timeout)
        ) as response:
            response.raise_for_status()
            data = await response.json()

            if isinstance(data, dict):
                items = data.get('data', data.get('items', data.get('results', [data])))
            else:
                items = data

            if not isinstance(items, list):
                items = [items]

            return [self._normalize_record(item, 'rest') for item in items]

    async def _fetch_csv(self) -> List[NormalizedRecord]:
        """Fetch from CSV URL."""
        async with self.session.get(
            self.config.url,
            headers=self.config.headers,
            timeout=aiohttp.ClientTimeout(total=self.config.timeout)
        ) as response:
            response.raise_for_status()
            content = await response.text()

            records = []
            reader = csv.DictReader(content.splitlines())
            for row in reader:
                records.append(self._normalize_record(dict(row), 'csv'))

            return records

    async def _fetch_websocket(self) -> List[NormalizedRecord]:
        """Fetch from WebSocket."""
        records = []
        try:
            async with websockets.connect(
                self.config.url,
                open_timeout=self.config.timeout,
                close_timeout=self.config.timeout
            ) as ws:
                if self.config.query:
                    await ws.send(self.config.query)

                try:
                    while True:
                        message = await asyncio.wait_for(
                            ws.recv(),
                            timeout=min(5.0, float(self.config.timeout))
                        )
                        if isinstance(message, bytes):
                            message = message.decode('utf-8')
                        data = json.loads(message)
                        if isinstance(data, list):
                            for item in data:
                                records.append(self._normalize_record(item, 'websocket'))
                        else:
                            records.append(self._normalize_record(data, 'websocket'))

                        if isinstance(data, dict) and (data.get('end') or data.get('type') == 'complete'):
                            break
                except asyncio.TimeoutError:
                    pass  # End of stream or stream timeout reached gracefully
        except Exception as e:
            if not records:
                raise e

        return records

    async def _fetch_graphql(self) -> List[NormalizedRecord]:
        """Fetch from GraphQL endpoint."""
        query = self.config.query or "{ data { id name value timestamp status level } }"

        async with self.session.post(
            self.config.url,
            json={"query": query},
            headers={**(self.config.headers or {}), "Content-Type": "application/json"},
            timeout=aiohttp.ClientTimeout(total=self.config.timeout)
        ) as response:
            response.raise_for_status()
            result = await response.json()

            data = result.get('data', {})
            if isinstance(data, dict):
                items = list(data.values())
                if len(items) == 1 and isinstance(items[0], list):
                    items = items[0]
            else:
                items = data if isinstance(data, list) else [data]

            return [self._normalize_record(item, 'graphql') for item in items]

    async def _fetch_local_file(self) -> List[NormalizedRecord]:
        """Fetch from local file."""
        clean_url = self.config.url.replace('file://', '')
        path = Path(clean_url)

        if not path.exists():
            raise FileNotFoundError(f"Local file not found: {path}")

        content = path.read_text(encoding='utf-8')

        if path.suffix.lower() == '.json':
            data = json.loads(content)
            items = data if isinstance(data, list) else data.get('data', [data])
        elif path.suffix.lower() == '.csv':
            items = list(csv.DictReader(content.splitlines()))
        else:
            try:
                data = json.loads(content)
                items = data if isinstance(data, list) else data.get('data', [data])
            except Exception:
                items = list(csv.DictReader(content.splitlines()))

        return [self._normalize_record(item, 'local') for item in items]

    def _normalize_record(self, raw_data: Dict[str, Any], source_prefix: str) -> NormalizedRecord:
        """Normalize a record to common schema."""
        raw_str = json.dumps(raw_data, sort_keys=True, default=str)
        raw_hash = hashlib.sha256(raw_str.encode()).hexdigest()[:16]

        record_id = raw_data.get('id') or raw_data.get('_id') or f"{source_prefix}_{raw_hash}"

        mapping = self.config.fields_mapping or {}
        normalized_data: Dict[str, Any] = {}

        for common_field in self.COMMON_FIELDS:
            source_field = mapping.get(common_field, common_field)
            for variant in [source_field, source_field.lower(), source_field.upper(), f"_{source_field}"]:
                if variant in raw_data:
                    normalized_data[common_field] = raw_data[variant]
                    break
            else:
                if source_field in raw_data:
                    normalized_data[common_field] = raw_data[source_field]

        raw_ts = normalized_data.get('timestamp') or raw_data.get('timestamp') or raw_data.get('created_at') or raw_data.get('time')
        timestamp_str = normalize_timestamp(raw_ts)
        normalized_data['timestamp'] = timestamp_str

        raw_lvl = normalized_data.get('level') or raw_data.get('level') or raw_data.get('status') or raw_data.get('severity')
        level_str = normalize_level(raw_lvl)
        normalized_data['level'] = level_str

        normalized_data['_raw'] = raw_data

        return NormalizedRecord(
            id=str(record_id),
            source=self.config.id,
            timestamp=timestamp_str,
            level=level_str,
            data=normalized_data,
            raw_hash=raw_hash
        )


class DataPipeline:
    """Multi-source data aggregation pipeline."""

    def __init__(self, sources: List[SourceConfig], output_dir: str = "./output"):
        self.sources = sources
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.last_state_file = self.output_dir / "last_state.json"
        self.dot_last_state_file = self.output_dir / ".last_state.json"

    async def run(self, deduplicate: bool = True, incremental: bool = True) -> PipelineResult:
        """Execute the pipeline."""
        start_time = datetime.now()

        last_hashes = set()
        if incremental:
            for state_file in (self.last_state_file, self.dot_last_state_file):
                if state_file.exists():
                    try:
                        last_state = json.loads(state_file.read_text(encoding='utf-8'))
                        hashes = set(last_state.get('record_hashes', []))
                        last_hashes.update(hashes)
                        if hashes:
                            print(f"Incremental mode: loaded {len(hashes)} record hashes from {state_file.name}")
                    except Exception:
                        pass

        async with aiohttp.ClientSession() as session:
            fetchers = [
                DataSourceFetcher(session, config)
                for config in self.sources
            ]

            tasks = [fetcher.fetch() for fetcher in fetchers]
            results = await asyncio.gather(*tasks, return_exceptions=True)

        all_records: List[NormalizedRecord] = []
        fetch_results: List[FetchResult] = []

        for result in results:
            if isinstance(result, Exception):
                print(f"Fetch failed with exception: {result}")
                continue
            fetch_results.append(result)
            all_records.extend(result.records)

        seen_hashes = set()
        unique_records = []
        duplicates = 0

        for record in all_records:
            if deduplicate:
                if record.raw_hash in last_hashes or record.raw_hash in seen_hashes:
                    duplicates += 1
                    continue
                seen_hashes.add(record.raw_hash)
            unique_records.append(record)

        # Sort strictly by ISO 8601 timestamp string ascending
        unique_records.sort(key=lambda r: r.timestamp)

        summary = self._generate_summary(unique_records, fetch_results)

        end_time = datetime.now()

        pipeline_result = PipelineResult(
            start_time=start_time.isoformat(),
            end_time=end_time.isoformat(),
            total_duration_seconds=(end_time - start_time).total_seconds(),
            sources=fetch_results,
            total_records=len(all_records),
            unique_records=len(unique_records),
            duplicates_removed=duplicates,
            summary=summary
        )

        self._save_outputs(pipeline_result, unique_records, last_hashes.union(seen_hashes))

        return pipeline_result

    def _generate_summary(self, records: List[NormalizedRecord], results: List[FetchResult]) -> Dict[str, Any]:
        """Generate summary statistics."""
        summary = {
            "sources": {
                r.source_id: {
                    "status": r.status,
                    "records": r.records_count,
                    "duration": r.duration_seconds
                }
                for r in results
            },
            "total_fetched": sum(r.records_count for r in results),
            "total_unique": len(records),
            "by_source": {},
            "time_range": {
                "earliest": records[0].timestamp if records else None,
                "latest": records[-1].timestamp if records else None
            }
        }

        for record in records:
            source = record.source
            summary["by_source"][source] = summary["by_source"].get(source, 0) + 1

        return summary

    def _save_outputs(self, result: PipelineResult, records: List[NormalizedRecord], hashes: set):
        """Save pipeline outputs."""
        merged_path = self.output_dir / "merged_data.json"
        merged_data = {
            "metadata": {
                "generated_at": result.end_time,
                "duration_seconds": result.total_duration_seconds,
                "total_records": result.unique_records,
                "duplicates_removed": result.duplicates_removed
            },
            "summary": result.summary,
            "data": [asdict(r) for r in records]
        }
        merged_path.write_text(json.dumps(merged_data, indent=2, ensure_ascii=False), encoding='utf-8')
        print(f"Merged data saved: {merged_path}")

        summary_path = self.output_dir / "summary.json"
        summary_path.write_text(json.dumps(result.summary, indent=2, ensure_ascii=False), encoding='utf-8')
        print(f"Summary saved: {summary_path}")

        state = {
            "last_run": result.end_time,
            "record_hashes": list(hashes),
            "record_count": len(hashes)
        }
        state_json = json.dumps(state, indent=2)
        self.last_state_file.write_text(state_json, encoding='utf-8')
        self.dot_last_state_file.write_text(state_json, encoding='utf-8')
        print(f"State saved for incremental updates: {self.last_state_file}")


def load_config(config_path: str) -> List[SourceConfig]:
    """Load pipeline configuration."""
    path = Path(config_path)

    if not path.exists():
        raise FileNotFoundError(f"Config not found: {config_path}")

    with open(path, 'r', encoding='utf-8') as f:
        if path.suffix.lower() in ['.yml', '.yaml']:
            import yaml
            data = yaml.safe_load(f)
        else:
            data = json.load(f)

    sources = []
    for src in data.get('sources', []):
        config = SourceConfig(
            id=src.get('id', ''),
            name=src.get('name', ''),
            type=src.get('type', ''),
            url=src.get('url', ''),
            timeout=src.get('timeout', 30),
            retries=src.get('retries', 2),
            retry_delay=src.get('retry_delay', 2),
            headers=src.get('headers'),
            query=src.get('query'),
            fields_mapping=src.get('fields_mapping')
        )
        sources.append(config)

    return sources


async def main():
    """Main entry point."""
    if len(sys.argv) < 2:
        print("Usage: python data_pipeline.py <config_file> [output_dir]")
        print("\nConfig format (JSON/YAML):")
        print("""
sources:
  - id: api1
    name: "REST API"
    type: "rest_api"
    url: "https://api.example.com/data"
    timeout: 30
    retries: 2
    fields_mapping:
      id: "record_id"
      name: "title"
      
  - id: csv1
    name: "CSV Export"
    type: "csv_url"
    url: "https://example.com/export.csv"
    
  - id: local1
    name: "Local JSON"
    type: "local_file"
    url: "file://./data/local.json"
""")
        sys.exit(1)

    config_path = sys.argv[1]
    output_dir = sys.argv[2] if len(sys.argv) > 2 else "./output"

    try:
        sources = load_config(config_path)
        pipeline = DataPipeline(sources, output_dir)
        result = await pipeline.run(deduplicate=True, incremental=True)

        print(f"\n✅ Pipeline complete!")
        print(f"Duration: {result.total_duration_seconds:.2f}s")
        print(f"Total records: {result.total_records}")
        print(f"Unique records: {result.unique_records}")
        print(f"Duplicates removed: {result.duplicates_removed}")

        if result.total_duration_seconds < 15:
            print(f"✅ Performance: Completed in <15 seconds")
        else:
            print(f"⚠️ Performance: Took {result.total_duration_seconds:.2f}s (target: <15s)")

    except Exception as e:
        print(f"Pipeline failed: {e}")
        sys.exit(1)


if __name__ == '__main__':
    asyncio.run(main())
