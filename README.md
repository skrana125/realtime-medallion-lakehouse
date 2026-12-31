# Real-Time Medallion Lakehouse & Anomaly Detection Pipeline

Kafka (KRaft, 4.4.0) -> PySpark Structured Streaming -> Delta Lake (Bronze -> Silver -> Gold)
with Liquid Clustering, rolling-window anomaly detection, a Streamlit test UI and an LLM
explainer (choose Gemini, OpenAI, Anthropic, Groq, OpenRouter, Mistral or Ollama, or let it pick automatically).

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
    BE --> S[silver_stream.py<br/>in-batch dedup + insert-only MERGE]
    S --> SE[(silver events<br/>CLUSTER BY event_date, category)]
    SE --> G[gold_stream.py<br/>1-min windows + per-event anomaly scoring]
    G --> GM[(gold category_metrics)]
    G --> GA[(gold alerts)]
    M[maintenance.py<br/>OPTIMIZE + VACUUM] -.scheduled.-> SE
    M -.-> GM
    EV[evaluate_alerts.py<br/>precision / recall] -.-> GA
    GA --> L[llm.py<br/>any provider -> rule-based]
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

Pick a data mode, start/stop its streams, send data, see layer counts and alerts, run that mode's validation, and explain an alert with the LLM.

Design notes:

- **Overview**: a health banner (healthy / partly running / feed gone quiet / Kafka down), a wall of six equal-height
  KPI cards with sparklines (events/s, latest event, pipeline lag, quarantined, alerts, Silver events) and four charts.
  It refreshes itself every few seconds; Delta reads are cached per table version so idle refreshes are cheap.
- **Sidebar**: a live pipeline card (per-process status, Start/Stop, a warning when another mode's pipeline is still
  running) and a collapsed Connection section for Kafka, topic, data folder and thresholds.
- **Alerts**: severity totals, filters, CSV export and one card per alert, each with its own *Explain with AI* button;
  the provider and model are chosen in the *AI settings* popover.
- **Theme**: indigo accent with light and dark variants in `.streamlit/config.toml` (system fonts, no custom CSS).
- Process liveness uses the OS API directly (`OpenProcess` on Windows) because `tasklist` took up to two minutes here.

### Three data sources (one UI selector)

The top of the dashboard has a selector with three options. **Each pipeline is isolated**: its own Kafka topic,
Delta tables, checkpoints, logs and alert thresholds under `<data dir>/modes/<name>/`, so sources never mix and
each one is validated on its own. The sidebar's Start all / Stop all and the Layer counts, Alerts and Validation
tabs all follow the selection.

| Option | Input | What the **Validation** tab proves |
| ------ | ----- | ---------------------------------- |
| Synthetic data generator | `producer.py` with adjustable malformed/duplicate/late/spike rates | Exact reconciliation against the generator's manifest (events sent, malformed injected = quarantined, unique valid events = Silver rows) plus alert precision and recall against the injected spikes |
| Upload my own file | CSV / JSON / JSONL, column mapping, `ingest.py` | The file is validated **before** sending (numeric amount, valid timestamps, duplicate mappings, 50% invalid-rows guard, row limit). Afterwards: every row arrived, the predicted invalid rows were quarantined exactly, every valid row reached Silver and Silver holds nothing you did not upload |
| Real-time public feed | A dropdown of six live feeds, `live_feeds.py` | Medallion checks plus source-specific proof the data is genuine (below) |

**Real-time feeds** (all public, no API key; pick one in the dropdown, press Start all, then Start live feed):

| Feed | Transport | Endpoint | `amount` (anomaly signal) |
| ---- | --------- | -------- | ------------------------- |
| Coinbase Crypto Trades | WebSocket push | `wss://ws-feed.exchange.coinbase.com` (`ticker`) | Trade notional in USD (`price x last_size`): whale trades spike |
| Bluesky Live Posts | WebSocket push | `wss://jetstream2.us-east.bsky.network/subscribe` | Post length in characters |
| Wikimedia Live Edits | SSE push | `https://stream.wikimedia.org/v2/stream/recentchange` | Byte-size change of the edit |
| Live Flights (adsb.fi) | REST poll, 10 s | `https://opendata.adsb.fi/api/v3/lat/{lat}/lon/{lon}/dist/{dist}` | Aircraft ground speed (knots) |
| NYC Citi Bike Stations | REST poll, 60 s | `https://gbfs.citibikenyc.com/gbfs/en/station_status.json` | Bikes available at the station |
| USGS Live Earthquakes | REST poll, 60 s | `https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/{all_hour,all_day}.geojson` | Earthquake magnitude |

Each feed has one optional setting in the UI (Coinbase products, Bluesky language, Wikimedia wiki, flight area as
`lat,lon,radius`, earthquake window). CLI: `python src\live_feeds.py --source coinbase [--option BTC-USD] [--limit N]`.

Things worth knowing, all found by running against the real feeds:

- The endpoints in the original wish list were checked first. Bluesky's `jetstream.us-east.bsky.network/xrpc/...`
  URL returns HTTP 400, so the bridge uses the documented `jetstream2.us-east.bsky.network/subscribe` hosts and
  falls over to the other three. Citi Bike's feed has no region on `station_status`, so station metadata is joined
  in (hourly) to group stations by dock capacity.
- `amount` must be > 0 everywhere, so zero values are skipped and counted: stationary aircraft, stations with no
  bikes, zero-size trades, non-positive earthquake magnitudes.
- Each feed has its own alert profile in `src/config.py` (thresholds measured on live data) because "amount"
  means USD, bytes, characters, knots, bikes or magnitude. Per-user "velocity" alerts are switched off where a
  5-minute sum is meaningless (flights, bikes, quakes).
- Poll sources emit one event per real-world observation with a stable id (flight position time, station report
  time, quake id), so re-polling an unchanged value is deduplicated by Silver.
- Bluesky post length is a weak anomaly signal (hard limit 300), and earthquakes are sparse (one every few
  minutes): expect few or no alerts from those, which is correct rather than broken.
- Live validation is per source (`validation.LIVE_RULES`): id format, ids consistent with the user/category
  fields, valid event types and categories, plausible amount range, no synthetic UUID ids, no future timestamps,
  and ingestion lag between the real event and Bronze.

All pipelines also run the generic medallion checks on their own tables (schema, nulls, duplicates,
Bronze -> Silver -> Gold reconciliation, alert rules with that pipeline's thresholds). CLI:
`python src\validation.py --mode synthetic|upload|live_<source>`.

Upload details: only `user_id` and `amount` are required. A missing `event_id` is a hash of the row
(re-uploading a file creates no duplicates), a missing timestamp becomes the upload time, and missing
`event_type`/`category` get defaults. Rows with an unreadable or non-positive amount, an unreadable
timestamp or no user are still sent and land in the quarantine table, never dropped silently.
CLI: `python src\ingest.py --file data.csv [--map amount=total] [--dry-run]`.

Alert precision/recall needs the synthetic generator's ground truth and only applies to the synthetic option.
### AI explanations (choose a provider)

`src/llm.py` explains an alert with the provider you pick in the sidebar (**AI explanations**):
Gemini, OpenAI, Anthropic (Claude), Groq, OpenRouter, Mistral, or Ollama (local or cloud).
Groq, OpenRouter and Mistral use the OpenAI-compatible API; set `OPENAI_BASE_URL` to point the OpenAI option
at any other compatible server (LM Studio, vLLM, Azure, ...).

- **Auto** (default) tries each provider that has a key, in the order above, and ends with Ollama.
- Naming one provider uses only that one, so you always know who answered ("Answered by: ...").
- Each provider has a **Model** menu. Once its key is set the list is loaded from the provider itself (only text
  models; cached for ten minutes, **Reload model list** refreshes it). Without a key you see a built-in list:
  Gemini 3 and later, OpenAI GPT-5 and later (only those that work on Chat Completions, so not the `-pro`, cyber or
  codex models), and every current Claude model (the Mythos models need Anthropic's verification programme).
  "Provider default" keeps the built-in choice, and "Custom model name ..." accepts any name.
- **Test connection** sends one tiny request and shows the provider's own error (bad key, quota, wrong model).
- If nothing answers you still get a rule-based summary that says what to fix, so the pipeline never depends on an LLM.

Keys come from the environment, a `.env` file (git-ignored, copy `.env.example`), or the sidebar password box
(kept only in that browser session). Optional model overrides: `OPENAI_MODEL`, `ANTHROPIC_MODEL`, `GROQ_MODEL`,
`OPENROUTER_MODEL`, `MISTRAL_MODEL`, `GEMINI_MODELS` (comma separated, tried in order, the last one that worked
is tried first next time) and `OLLAMA_MODEL`/`OLLAMA_HOST`. `LLM_PROVIDER` sets the default choice.

### Config via environment

Copy `.env.example`. Main variables: `LAKEHOUSE_DATA_DIR`, `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, `LAKEHOUSE_TOPIC_PREFIX`, `ALERT_PROFILE`,
`WATERMARK_DELAY`, `TRIGGER_INTERVAL`, `MAX_OFFSETS_PER_TRIGGER`, `LOG_LEVEL`, and the alert
thresholds (`ALERT_ZSCORE`, `ALERT_MIN_BASELINE_EVENTS`, `ALERT_AMOUNT_ABS`, `ALERT_BASELINE_MINUTES`,
`USER_VELOCITY_WINDOW_SECONDS`, `USER_VELOCITY_THRESHOLD`).
`make test | lint | quality | maintain | evaluate | bench | up | down` wrap the common commands.

## How it works (design decisions)

- **Bronze** is exactly-once: Kafka offsets are checkpointed, and each write carries a Delta
  `txnAppId`/`txnVersion`, so a micro-batch replayed after a crash is skipped instead of appended
  twice. The raw payload is kept. `maxOffsetsPerTrigger` bounds batch size after outages.
- **Silver** dedups on `event_id` with an insert-only `MERGE` per micro-batch. There is deliberately
  no `withWatermark` + `dropDuplicates` here: that state silently drops events that arrive later than
  the watermark (the producer injects 3-8 min late events), which the earlier version did.
- **Gold** scores each new event against the statistics of *earlier* events only (per-category
  baseline over the previous 30 min, excluding the event itself), plus a per-user trailing 5-minute
  spend alert that fires once, when the threshold is crossed. Each micro-batch recomputes the windows
  it touches from Silver and MERGEs them, so replays and late events are idempotent.
- **Maintenance** (`OPTIMIZE` + `VACUUM`, 7-day retention) lives in `src/maintenance.py`, run on a
  schedule, so compaction never adds latency spikes to the streaming write path.
- **Observability**: JSON logs (`timestamp, level, service, batch_id, row_count, duration_ms`) and a
  `StreamingQueryListener` logging input/processed rows per second, batch duration and watermark.
  `SIGINT`/`SIGTERM` stop the query cleanly.
- The producer writes every injected spike to `lakehouse_data/ground_truth/spikes.jsonl`;
  `src/evaluate_alerts.py` scores alerts against it.

### Crash-recovery test

Kill Silver mid-run, restart it, then check Silver for duplicates:

```powershell
python src\bronze_stream.py ; python src\silver_stream.py     # separate terminals
python src\producer.py --events 30000 --rate 0
# hard-kill the silver process once a few batches have committed, then start it again
python src\silver_stream.py
python src\quality_checks.py
```

Measured run (30,000 events, Silver force-killed mid-run and restarted): `unique_event_id: 0
duplicates` and `silver = bronze_distinct = 28,596`.
## Tests

```powershell
pytest
```

Covers file ingestion/column mapping, the live Wikimedia mapper and SSE parser, bronze routing/quarantine and replay idempotency, silver idempotent MERGE, the anomaly
detector (baseline excludes the event itself, per-user velocity fires once), idempotent gold batches
with late-event refresh, and the LLM fallback chain (mocked). CI runs ruff, pytest and
`docker compose config` on every push. Each Spark test takes a while on Windows.

## Benchmark

`python benchmarks\run_benchmark.py --events 50000` (isolated topic and data dir; runs the same
stream definitions as production, only the trigger is 2 s).

Measured run (50,000 events, 14 logical CPUs, Spark `local[*]`, Windows, single-node Kafka,
10k offsets per trigger; the producer sent 50k events in about 7 s):

| Metric | Result |
| ------ | ------ |
| End-to-end events/sec (produce to gold settled) | 219 (229 s total) |
| Micro-batch p50 / p95 (trigger execution) | bronze 27.5 s / 36.5 s, silver 20.6 s / 21.1 s, gold 41.2 s / 49.9 s |
| Silver files before / after OPTIMIZE | 6 / 1 |
| Filter query median before / after OPTIMIZE | 604 ms / 406 ms |
| Group-by query median before / after OPTIMIZE | 745 ms / 519 ms |
| Quarantined | about 2% (1,034 / 50,000 in the first run; 20/20 quality checks passed on that data) |
| Silver duplicates | 0 (first run: silver rows = bronze distinct events, 0% dropped) |
| Alert precision (amount-based) | 100% (612 / 612 flagged are injected spikes) |
| Alert recall: all injected spikes / spikes > 200 | 63.9% / 72.9% |
| Per-user velocity alerts | 125 |

Honest caveats:

- Batches are slow because local Spark on Windows has high per-batch overhead and all three streams
  share one JVM. Only 4-6 micro-batches per stream were sampled, so p95 is rough.
- Compared with the first version (182 events/s, 46,722 silver rows) throughput is higher and Silver
  no longer drops late events (47,502 rows; in the first run Silver equalled the distinct valid Bronze events exactly).
- Recall is bounded by the generator: a "spike" is a 8-15x multiple of a 5-120 amount, so about a
  third of spikes land below the 4-sigma threshold (~195) and cannot be separated from normal
  traffic. Spikes also inflate the baseline std they are scored against, which costs some recall.
- OPTIMIZE gains are modest at this size; they grow with file count.

## Known limits

- Alerts are upserted and never retracted if a later event changes a baseline.
- Only the Gemini path has been called with a real key. OpenAI, Anthropic, Groq, OpenRouter and Mistral are covered by request-shape unit tests and bad-key error checks, and Ollama has not been exercised against a
  real Ollama server (not installed here).
- Single-node, local Spark; no schema registry, auth or Kafka replication.




