# FogGate

Event-driven North India CAT-III airport fog and runway-hold decision engine running on AWS (`ap-southeast-2`).

Live Deployment: https://ljbeqto7qe.execute-api.ap-southeast-2.amazonaws.com

---

## Problem

During December and January across North India (`DEL`, `IXC`, `ATQ`, `LKO`, `JAI`, `SXR`), radiation fog often forces CAT-II / CAT-IIIB Low Visibility Procedures while airline schedules continue showing "On Time" until passengers are already at the terminal. Official aviation **METAR** and **24-hour TAF** bulletins flag visibility trends and runway minimums hours earlier.

## Architecture

- **EventBridge Scheduler (`foggate-15m-ingest`):** Triggers `foggate-ingest-scheduler` every 15 minutes to fan out monitored airports across **SQS (`foggate-ingest-queue`)** backed by a 7-day DLQ (`maxReceiveCount: 3`).
- **Concurrent Telemetry Ingestion (`src/foggate/feeds.py`, `src/foggate/icao_parser.py`):**
  - Strictly lexes raw ICAO METAR tokens (`R28/0125V0300U` RVR + trend, prevailing visibility, `FG`/`MIFG`/`VV///`, temp/dewpoint spread, QNH) and 24-hour TAF change groups (`BECMG`, `TEMPO`).
  - Combines METAR/TAF from `aviationweather.gov` with **Open-Meteo** hourly shortwave solar radiation and dew-point spread for fog burn-off estimation.
  - Queries **OpenSky Network ADS-B** around each hub behind a graceful circuit breaker (`status: live | degraded`) so upstream rate limits or Lambda egress latency never block updates.
- **DynamoDB Single-Table State & Transition Fencing (`src/foggate/store.py`):**
  - Tracks per-hub `LATEST` state and time-series deltas (`TS#...`, 7-day TTL) in `foggate-state`.
  - Uses conditional `state_epoch` checks (`ConditionExpression`) so concurrent ingest executions cannot double-trigger downstream alerts.
  - Enforces passenger flight-watch idempotency via `TransactWriteItems` (`WATCH#{id}` + `IDEMP#{key}` -> `409 Conflict` on duplicate retries).
- **Step Functions + Amazon Polly + SQS (`infra/template.yaml`, `src/foggate/handlers.py`):**
  - Triggers `foggate-transition-pipeline` when an airport crosses CAT visibility thresholds (or during the labeled Jan 14, 2024 DEL blackout replay).
  - Synthesizes bilingual English + Hindi SSML voice briefings via **Amazon Polly (`Aditi`)**, stores MP3 clips in **S3** (7-day lifecycle expiration), and dispatches matched flight alerts through **SQS (`foggate-alert-queue`)**.
- **Operations UI (`src/foggate/static/index.html`):** Dark Leaflet airspace view showing 6 North India hubs, CAT visibility circles, raw METAR/TAF tokens, 24h forecast table, `CAT-IIIB Jet` vs `Regional ATR-72` departure verdicts, Polly `Aditi` playback, and explicit `HISTORICAL REPLAY` tagging.

---

## Repository Structure

- `src/foggate/icao_parser.py` - Deterministic ICAO METAR/TAF lexer, CAT tier classifier, burn-off verdict engine, bilingual SSML formatter
- `src/foggate/feeds.py` - Parallel feed aggregator (`aviationweather.gov`, Open-Meteo, OpenSky circuit breaker) + Jan 14, 2024 replay builder
- `src/foggate/store.py` - DynamoDB single-table store and SQLite mirror with conditional transition fencing & `TransactWriteItems` idempotency
- `src/foggate/aws_services.py` - Amazon Polly `Aditi`, S3 presigning, SQS queues, Step Functions orchestration
- `src/foggate/handlers.py` - HTTP API v2 router, EventBridge scheduler, SQS workers, Step Functions task handlers
- `infra/template.yaml` - CloudFormation stack for `ap-southeast-2`
- `scripts/deploy_aws.py` - Deterministic bundle builder and CloudFormation/Lambda deployer
- `eval/transition_race_bench.py` - 50-thread concurrency benchmark for transition fencing and watch deduplication
- `tests/` - Unit tests for lexer parsing, verdicts, store locks, API routing, and EventBridge/SQS workers

---

## Observed Verification Results

- **Pytest Suite (`pytest -v`):** 5 passed (`test_foggate_core.py` + `test_foggate_handlers.py`).
- **Concurrency Race Benchmark (`python eval/transition_race_bench.py`):** 50 concurrent threads -> strictly `1` transition lock winner (`49` fenced) and `1` watch idempotency winner (`49` duplicates blocked), `p50 = 23.38 ms`, `p95 = 26.42 ms`.
- **Live AWS `ap-southeast-2` Stack Verification (`https://ljbeqto7qe.execute-api.ap-southeast-2.amazonaws.com`):**
  - `GET /` -> HTTP `200` (`26,396` bytes)
  - `GET /api/health` -> HTTP `200` (`store_backend: "dynamodb"`, `polly_voice: "Aditi"`, `eventbridge_schedule: "rate(15 minutes)"`)
  - `POST /api/ingest` -> HTTP `200` in `6.85s` across all 6 hubs (`metar: live` verified for `VIDP`, `VICG`, `VIAR`, `VILK`, `VIJP`, `VISR`; OpenSky circuit breaker tested cleanly)
  - `POST /api/watches` duplicate retry -> HTTP `201` then HTTP `409 duplicate_idempotency_key`
  - `POST /api/replay` (`VIDP` historical Jan 14, 2024 sequence) -> HTTP `200` (`CAT_IIIB`), Step Functions execution reached `SUCCEEDED`, Amazon Polly `Aditi` S3 presigned MP3 verified HTTP `200` (`audio/mpeg`, `167,123` bytes), and armed watch `wch-8eddefca81` updated to `ALERTED` (`alerts_sent: 1`).

---

## Local Setup & Deploy

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
pip install "botocore[crt]"

pytest -v
python eval/transition_race_bench.py

set AWS_PROFILE=aws-project
set AWS_REGION=ap-southeast-2
python scripts/deploy_aws.py
```

## License

MIT - see [LICENSE](LICENSE).
