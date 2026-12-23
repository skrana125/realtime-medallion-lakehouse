# Real-Time Medallion Lakehouse & Anomaly Detection Pipeline

Streaming pipeline: Kafka (KRaft, 4.4.0) → PySpark Structured Streaming → Delta Lake
(Bronze → Silver → Gold) with Liquid Clustering and rolling-window anomaly detection.

## Status

Project scaffold only. Components are being built day by day:

- [ ] Day 1: Producer & Kafka
- [ ] Day 2: Bronze layer
- [ ] Day 3: Silver layer (idempotent MERGE)
- [ ] Day 4: Gold layer, liquid clustering, anomaly alerts
- [ ] Day 5: Benchmarks, tests, architecture diagram

## Stack

| Component        | Version                                   |
| ---------------- | ----------------------------------------- |
| Kafka            | `apache/kafka:4.4.0` (KRaft, no ZooKeeper) |
| PySpark          | 4.3.0 (Java 17+)                          |
| Delta Lake       | `delta-spark==4.5.0` (Scala 2.13)         |
| Kafka connector  | `spark-sql-kafka-0-10_2.13:4.3.0`         |

## Getting started

```bash
docker compose up -d
python -m venv .venv
.venv\Scripts\activate          # Windows
pip install -e ".[dev]"
```

## Architecture

```mermaid
flowchart LR
    P[producer.py] -->|JSON events| K[(Kafka topic)]
    K --> B[bronze_stream.py]
    B --> BQ[(bronze_quarantine)]
    B --> BE[(bronze_events)]
    BE --> S[silver_stream.py]
    S --> SE[(silver_events)]
    SE --> G[gold_stream.py]
    G --> GA[(gold_anomaly_alerts)]
    QC[quality_checks.py] -.-> BE
    QC -.-> SE
    QC -.-> GA
```

## Benchmarks

Results will be added after the Day 5 burst test (events/sec, micro-batch p95 latency,
query latency before vs. after `OPTIMIZE`).
