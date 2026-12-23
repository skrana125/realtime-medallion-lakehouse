# Real-Time Medallion Lakehouse & Anomaly Detection Pipeline

Kafka (KRaft, 4.4.0) -> PySpark Structured Streaming -> Delta Lake (Bronze -> Silver -> Gold)
with Liquid Clustering, rolling-window anomaly detection, a Streamlit test UI and an LLM
explainer (Gemini first, automatic fallback to Ollama).

## Stack

| Component       | Version                                    |
| --------------- | ------------------------------------------ |
| Kafka           | `apache/kafka:4.4.0` (KRaft, no ZooKeeper) |
| PySpark         | 4.3.0 (Java 17+; tested with JDK 25)       |
| Delta Lake      | `delta-spark==4.5.0` (Scala 2.13)          |
| Kafka connector | `spark-sql-kafka-0-10_2.13:4.3.0`          |

## Architecture

```mermaid
flowchart LR
    P[producer.py<br/>faults: malformed, duplicate, late, spike] -->|JSON| K[(Kafka topic)]
    K --> B[bronze_stream.py]
    B --> BQ[(bronze quarantine)]
    B --> BE[(bronze events)]
    BE --> S[silver_stream.py<br/>watermark + dedup + MERGE]
    S --> SE[(silver events<br/>CLUSTER BY event_date, category)]
    SE --> G[gold_stream.py<br/>1-min windows + z-score]
    G --> GM[(gold category_metrics)]
    G --> GA[(gold anomaly_alerts)]
    GA --> L[llm.py<br/>Gemini -> Ollama -> rule-based]
    QC[quality_checks.py] -.-> BE
    QC -.-> SE
    QC -.-> GA
    UI[dashboard.py<br/>Streamlit] -.controls/reads.-> B
```

## Run it

1. Kafka: `docker compose up -d` (or any Kafka on `127.0.0.1:9092`).
2. Python env:
   ```powershell
   python -m venv .venv
   .venv\Scripts\activate
   pip install -e ".[dev]"
   ```
3. **Windows only**, once: `powershell -File scripts\setup_windows.ps1` (builds two small dev
   helpers from `tools\` so Spark can run without a real Hadoop install; needs a JDK on disk).
4. Run the three streams in three terminals, then send data:
   ```powershell
   python src\bronze_stream.py
   python src\silver_stream.py
   python src\gold_stream.py
   python src\producer.py --events 5000 --rate 300 --spike 0.05
   python src\quality_checks.py
   ```
   Silver and gold wait for their upstream table, so the start order does not matter.

### UI

```powershell
streamlit run src\dashboard.py --server.address 127.0.0.1
```

Start/stop the streams, send test events (choose malformed/duplicate/late/spike rates),
see layer counts, alerts, run quality checks, and explain an alert with the LLM.

### LLM (Gemini -> Ollama)

`src/llm.py` tries Gemini first (`GEMINI_API_KEY`, optional `GEMINI_MODEL`). On a missing key,
error, timeout or empty/blocked answer it automatically falls back to Ollama
(`OLLAMA_HOST`, default `http://localhost:11434`; `OLLAMA_MODEL`, default `llama3.2`).
If both fail it returns a rule-based summary, so the pipeline never depends on an LLM.
Keys come from the environment (or the UI password box); nothing is stored.

### Config via environment

`LAKEHOUSE_DATA_DIR`, `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`.

## Tests

```powershell
pytest
```

Covers bronze routing/quarantine, silver idempotent MERGE, gold metrics + anomalies, and the
LLM fallback chain (mocked). Each Spark test takes a while on Windows.

## Benchmark

`python benchmarks\run_benchmark.py --events 50000` (isolated topic and data dir).

Measured run (50,000 events, 14 logical CPUs, Spark `local[*]`, Windows, single-node Kafka,
2 s trigger, 10k offsets per trigger; the producer sent 50k events in about 10 s):

| Metric | Result |
| ------ | ------ |
| End-to-end events/sec (produce to silver settled) | about 182 (275 s total) |
| Micro-batch p95 (trigger execution) | bronze 41 s, silver 48 s, gold 70 s |
| Silver files before / after OPTIMIZE | 24 / 1 |
| Filter query median before / after OPTIMIZE | 829 ms / 490 ms |
| Group-by query median before / after OPTIMIZE | 1075 ms / 795 ms |

Honest caveats: these are slow because local Spark on Windows has high per-batch overhead
(many small tasks, a local-FS shim, 4 shuffle partitions, and all three streams sharing one
JVM). Only 6 bronze/silver and 3 gold micro-batches were sampled, so the p95s are rough.
Silver held 46,722 of 50,000 events after removing about 2% malformed and about 3% duplicates.
Raw output: `benchmarks/last_result.json`.

## Known limits

- Gold alerts are per `(1-minute window, category)`; per-user velocity is not implemented.
- Alerts are upserted and never retracted if a window later stops qualifying.
- The Gemini path has not been called with a real key and the Ollama path has not been called
  against a real Ollama server (not installed here); both are tested with mocks only.
