# FogGate

Event-driven North India CAT-III airport fog and passenger departure decision engine built on AWS (`ap-southeast-2`).

> **AWS Live Deployment Status (Dec 20, 2026):** FogGate was deployed and verified end-to-end on AWS `ap-southeast-2` (`https://ljbeqto7qe.execute-api.ap-southeast-2.amazonaws.com`) on Dec 17. AWS placed a routine project-verification hold on Dec 18; verification documents were submitted on Dec 20 and are under review, so the live API Gateway endpoint may return `404` until AWS restores the project. You can run the complete app locally against live `aviationweather.gov`, Open-Meteo, and OpenSky feeds in two commands (`python scripts/run_local.py`).

| Flights (Clear Night) | Trains (`NDLS -> UMB` Live `350 m` Fog) | Jan '24 Delhi Fog Replay (`50 m`) |
| :---: | :---: | :---: |
| ![FogGate Flights View](docs/clear.png) | ![FogGate Trains View](docs/trains.png) | ![FogGate Jan 24 Replay View](docs/replay.png) |

---

## Problem

During December and January across North India (`DEL`, `IXC`, `ATQ`, `LKO`, `JAI`, `SXR`), radiation fog forces CAT-II / CAT-IIIB Low Visibility Procedures while airline schedules continue showing "On Time" until travelers are already at the terminal at 4:30 AM. Official aviation **METAR** and **24-hour TAF** bulletins flag visibility drops hours earlier, buried in cryptic coded messages.

## Features & UI

- **Traveler-First Winter Airport Window (`src/foggate/static/index.html`):** Clean, jargon-free consumer view with a 16-bit pixel-art North India airport diorama (terminal, ATC tower with radar sweep, parked jet, distant plane in flight, snowdrifts), **3-layer semi-transparent moving winter fog plumes** driven by real visibility meters, and plain-English verdicts (`Regular Flight` vs `Small Plane`).
- **Dual Mode — Flights (6 Hubs) & Trains (10 Major North India Junctions):** Switch seamlessly between **airports** (`DEL`, `IXC`, `ATQ`, `LKO`, `JAI`, `SXR` with the pixel-art airport diorama) and **10 major North India winter fog railway junctions** powered by `GET /api/rail/hubs` (top nav shows the 6 trunk choke points: `NDLS` New Delhi, `CNB` Kanpur Central, `PRYJ` Prayagraj Jn, `UMB` Ambala Cantt, `LKO` Lucknow NR, `PNBE` Patna Jn; transfer dropdown adds `AGC` Agra Cantt, `ASR` Amritsar Jn, `JP` Jaipur Jn, `JAT` Jammu Tawi — with real platform counts & walk times). Features a bespoke 16-bit Indian railway station & Vande Bharat/Shatabdi express train diorama with a **dynamic yellow-black station nameplate**, OHE catenary, 3-aspect fog signal, and headlamp beam. Interactive **`Transfer` (30–120 min)** and **`Live (5m) | Patchy (75m)`** update-freshness controls tackle the Winter Hacks *Fog Mode* "hard part" — surfacing the exact decision equation (`45m transfer - 40m fog delay - 11m UMB walk - 25m update buffer = -31m margin`) plus **2 corridor-specific reference backup trains** per junction (e.g., `12012 Kalka Shatabdi (+2h, ref) · 12058 Jan Shatabdi (+3h, ref)`). Uses live `aviationweather.gov` METAR where available and live Open-Meteo station-coordinate visibility for `CNB`/`PRYJ` and fallback stations.
- **Origin -> Destination Corridor Check (`GET /api/route`):** Pick both your departure hub and optional destination across the 6 monitored hubs. FogGate evaluates `worst(Origin, Destination)` across every time window and calls out the exact bottleneck end (for example, Delhi clear while Amritsar is fog-locked below minimums).
- **4 Clickable Departure Window Cards + Cab Wake-Up Advisory:** Instant comparison of `Right Now` (Live now), `+6 hrs`, `+12 hrs`, and `+24 hrs` displayed in **IST** (`Asia/Kolkata`, spanning tomorrow morning's fog peak), automatically highlighting the **`Best Clear Window`** and surfacing an exact IST **`Cab Advisory`** telling you when morning sun clears minimums.
- **1-Click Bilingual Family Update Copy:** Copies a clean English + Hindi WhatsApp-ready flight summary (`DEL` or `DEL -> ATQ`, visibility, verdict, and clearing IST window) for family tracking early-morning winter flyers.
- **Live Phone Push Alerts (`ntfy.sh`):** Arm a corridor-aware flight watch (fires when either origin *or* destination enters fog) with idempotent deduplication (`HTTP 409` on duplicate retries). Entering `ntfy:your-topic` sends a real live push notification to your phone via `ntfy.sh` when triggered (production SMS/WhatsApp is gated behind Meta/carrier DLT templates in India).
- **Jan 14, 2024 Delhi CAT-IIIB Replay:** One-click clearly labeled `HISTORICAL REPLAY` mode modeled on the documented Jan 14, 2024 Delhi ground-stop event (`50 m`, `FG VV///`).
- **Bilingual Voice Briefing:** Uses **Amazon Polly (`Aditi`)** English + Hindi SSML MP3s cached in S3 when running on AWS, with a clean local browser `speechSynthesis` preview fallback (`en-IN` / `hi-IN`) when running offline/locally.
- **Collapsible Technical Drawer + Live 50-Thread Race Proof:** Tucks the grayscale OpenStreetMap Leaflet radar map (`opensky.sample_aircraft`), 24h TAF forecast windows, raw METAR/TAF dispatch, AWS pipeline trace (`state_epoch`, `sfn_execution_arn`, history deltas), and an in-UI **Run 50-Thread Race Test** button (`POST /api/bench/race`) cleanly beneath the traveler view.
- **Explicit Scope Boundary:** Evaluates runway weather minimums across origin and destination 2-3 hours before airline SMS delays appear; does not track airline crew FDTL limits or inbound aircraft tail-number rotations.

## AWS Architecture (`infra/template.yaml`)

- **EventBridge (`foggate-15m-ingest`):** Triggers `foggate-ingest-scheduler` every 15 minutes to fan out all 6 hubs onto **SQS (`foggate-ingest-queue`)** backed by a 7-day DLQ (`maxReceiveCount: 3`).
- **Concurrent Ingestion (`src/foggate/feeds.py`, `src/foggate/icao_parser.py`):**
  - Strictly lexes raw ICAO METAR tokens (including `M0050` less-than RVR prefix handling, `R28/0125V0300U` trends, `CAVOK`, `FG`/`FZFG`/`MIFG`/`VV///`, sub-zero `M02/M02` dew-point spreads, and QNH) and 24-hour TAF `BECMG`/`TEMPO` change groups.
  - Fetches Open-Meteo hourly solar radiation & dew-point spread for fog burn-off estimation and OpenSky ADS-B airborne traffic behind a graceful circuit breaker (`status: live | degraded`).
  - Emits structured JSON warning logs when upstream weather APIs fail.
- **DynamoDB Single-Table State & Fencing (`src/foggate/store.py`):**
  - Stores per-hub `LATEST` state and time-series deltas (`TS#...`, 7-day TTL) in `foggate-state`.
  - Uses conditional `state_epoch` checks (`ConditionExpression`) so concurrent ingest executions cannot double-trigger downstream alerts.
  - Uses `TransactWriteItems` (`WATCH#{id}` + `IDEMP#{key}`) for idempotent flight watch subscriptions (`409 Conflict` on duplicate retries).
- **Step Functions + Polly + SQS (`src/foggate/handlers.py`, `src/foggate/aws_services.py`):**
  - Executes `foggate-transition-pipeline` only on CAT category transitions (or historical replay), with Retry/Backoff policies wrapping bilingual **Polly (`Aditi`)** SSML synthesis -> **S3** (7-day lifecycle expiration) -> **SQS (`foggate-alert-queue` + DLQ)** dispatch.
  - Exposed via **API Gateway HTTP API v2** and 6 Python 3.12 Lambdas.

## Repository Structure

- `src/foggate/icao_parser.py` - Deterministic ICAO METAR/TAF lexer (`M0050` prefix fix), CAT tier classifier, verdict engine, SSML & plain-text briefing builders
- `src/foggate/feeds.py` - Parallel live feed aggregator (`aviationweather.gov`, Open-Meteo, OpenSky circuit breaker) + Jan 14, 2024 replay builder
- `src/foggate/store.py` - DynamoDB single-table store and SQLite mirror with conditional transition fencing & `TransactWriteItems` idempotency
- `src/foggate/aws_services.py` - Polly `Aditi`, S3 presigning, SQS queues, Step Functions orchestration
- `src/foggate/handlers.py` - HTTP API v2 router, EventBridge scheduler, SQS workers, Step Functions task handlers
- `src/foggate/static/index.html` - Pixel-art winter diorama UI, moving fog plumes, IST Departure Window cards, Leaflet radar & AWS trace
- `infra/template.yaml` - CloudFormation stack for `ap-southeast-2`
- `scripts/deploy_aws.py` - Deterministic Lambda packager and CloudFormation deployer
- `scripts/run_local.py` - Zero-dependency local preview server against live public aviation feeds
- `eval/transition_race_bench.py` - 50-thread concurrency benchmark for transition fencing and watch deduplication
- `tests/` - Parametrized ICAO lexer, verdict, store, API, and EventBridge/SQS handler tests

## Observed Verification Results

- **Pytest Suite (`pytest -v`):** 25 passed in `0.35 s` (`test_foggate_core.py` + `test_foggate_handlers.py`, including `R28/M0050` `BELOW_MINIMUMS` boundary, sub-zero `M02/M02` Srinagar parsing, `CAVOK`, `VV001`/`VV///`, `CAT1_REGIONAL` vs `CAT3B_JET` divergence, `BECMG`/`TEMPO` TAF groups, Origin -> Destination `evaluate_route_verdict` corridors, `GET /api/route`, corridor watch destination-side replay dispatch, mocked `ntfy.sh` live push delivery/fallbacks for both flight and rail watches, `POST /api/bench/race`, `GET /api/rail/hubs` across all 10 major railway junctions, `POST /api/rail/connection` (`NDLS -> CNB`), and `NDLS -> CNB` watch idempotency + replay dispatch).
- **Concurrency Race Benchmark (`python eval/transition_race_bench.py` / `POST /api/bench/race`):** 50 concurrent threads -> strictly `1` transition lock winner (`49` fenced) and `1` watch idempotency winner (`49` duplicates blocked), `passed: true`.
- **Live Local Smoke Test (`scripts/run_local.py`):** Verified `GET /` (`200`), `GET /api/health` (`200`), `GET /api/airports` (`6` live hubs), `GET /api/route?origin=VIDP&dest=VIAR&tier=CAT3B_JET` (`200`), `POST /api/watches` (`201` -> duplicate `409`), `GET /api/watches?icao=VIDP` matching corridor watch `VIJP -> VIDP`, and `POST /api/replay` (`200`, `CAT_IIIB`, `alerts_dispatched: 1`).
- **Live AWS `ap-southeast-2` Verification (Dec 17):**
  - `GET /` -> HTTP `200`, `GET /api/health` -> HTTP `200` (`store_backend: "dynamodb"`, `polly_voice: "Aditi"`, `eventbridge_schedule: "rate(15 minutes)"`).
  - `POST /api/ingest` -> HTTP `200` in `6.85 s` across all 6 hubs (`metar: live` for `VIDP`, `VICG`, `VIAR`, `VILK`, `VIJP`, `VISR`; OpenSky circuit breaker tested cleanly).
  - `POST /api/watches` duplicate retry -> HTTP `201` then HTTP `409 duplicate_idempotency_key`.
  - `POST /api/replay` (`VIDP` Jan 14, 2024 sequence) -> HTTP `200` (`CAT_IIIB`), Step Functions execution reached `SUCCEEDED`, Amazon Polly `Aditi` S3 presigned MP3 verified HTTP `200` (`audio/mpeg`, `167,123` bytes), and watch `wch-8eddefca81` updated to `ALERTED` (`alerts_sent: 1`).

## Run Locally or Deploy to AWS

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
pip install "botocore[crt]"

# Run tests and 50-thread fencing benchmark
pytest -v
python eval/transition_race_bench.py

# Launch locally against live aviationweather.gov + Open-Meteo + OpenSky feeds
python scripts/run_local.py
# Open http://127.0.0.1:8000

# Deploy full serverless stack to AWS (ap-southeast-2)
set AWS_PROFILE=aws-project
set AWS_REGION=ap-southeast-2
python scripts/deploy_aws.py
```

## License

MIT - see [LICENSE](LICENSE).
