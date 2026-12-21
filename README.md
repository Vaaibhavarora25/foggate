# FogGate

[![CI](https://github.com/Vaaibhavarora25/foggate/actions/workflows/ci.yml/badge.svg)](https://github.com/Vaaibhavarora25/foggate/actions/workflows/ci.yml)

Live North India winter fog checker for flights (6 airports) and two-leg train connections (10 major railway junctions), built for AWS (`ap-southeast-2`).

- **Live App:** https://foggate.vercel.app
- **Demo Video (2:37):** https://youtu.be/d6Onj-Irz4w
- **AWS Stack (`ap-southeast-2`):** Defined end-to-end in `infra/template.yaml` (EventBridge, SQS + DLQs, 6 Lambdas, DynamoDB, Step Functions, Polly Aditi, S3, API Gateway HTTP API v2) with `$0` idle Polly spend across 576 daily polls and reproducible LocalStack 4.14.0 verification (`scripts/verify_localstack.py`: 20-worker DynamoDB race `1/19` & `1/19`, HTTP `409`, SQS+DLQ poison-message retry, and presigned S3).

| Flights (Clear Night) | Trains (`NDLS -> UMB` Live `350 m` Fog) | Jan '24 Delhi Fog Replay (`50 m`) |
| :---: | :---: | :---: |
| ![FogGate Flights View](docs/clear.png) | ![FogGate Trains View](docs/trains.png) | ![FogGate Jan 24 Replay View](docs/replay.png) |

---

## Why I built this

Every December and January across North India (`DEL`, `IXC`, `ATQ`, `LKO`, `JAI`, `SXR`), dense radiation fog slows down morning flights and trains. Airlines often keep showing "On Time" until travelers are already at the terminal at 4:30 AM. Official aviation **METAR** and **24-hour TAF** weather bulletins flag visibility drops hours earlier, just buried in coded strings normal travelers cannot read.

## What it does

- **Flights (6 hubs):** Check a single airport or an Origin to Destination route (`GET /api/route`) across `DEL`, `IXC`, `ATQ`, `LKO`, `JAI`, and `SXR`. Evaluates `worst(Origin, Destination)` for regular jets (`CAT-IIIB`) vs smaller aircraft (`CAT-I`), with a flat **24-hour fog outlook** IST timeline, `Best clear window` highlight, and IST cab advisory when fog is present. Selecting a destination also reveals inline `Layover`, `First flight` delay override, and `Live` vs `Stale (1h+)` update controls with a **5px proportional margin bar** (`Delay · Walk · Buffer` vs cutoff tick).
- **Trains (10 major North India junctions, AWS Winter Hacks "Fog Mode"):** Top strip covers the 6 trunk choke points (`NDLS` New Delhi 16 PF, `CNB` Kanpur Central 10 PF, `PRYJ` Prayagraj 10 PF, `UMB` Ambala Cantt 7 PF, `LKO` Lucknow NR 9 PF, `PNBE` Patna 10 PF). The `Changing at` dropdown adds `AGC` Agra Cantt, `ASR` Amritsar, `JP` Jaipur, and `JAT` Jammu Tawi. Pick your `Connection gap` (`30m–2h`), optional `First train` delay (`Auto` or `+20m…+90m`), and toggle `Live` vs `Stale (1h+)` updates to see the **5px proportional connection margin bar**, plain-English breakdown, dynamic yellow-black pixel station nameplate, subtle stale-signal blink, and 2 reference backup trains for that junction.
- **Alerts & sharing:** Arm a corridor-aware watch with duplicate protection (`HTTP 409`). Use `ntfy:your-topic` to get a clickable `ntfy.sh/<topic>` link for real phone pushes during demos (SMS/WhatsApp requires carrier DLT templates in India). Includes a 1-click English + Hindi WhatsApp update copy button.
- **Voice briefings:** Uses Amazon Polly (`Aditi`) English + Hindi SSML MP3s cached in S3 on AWS, with browser `speechSynthesis` fallback locally/on Vercel.
- **Corridor Jan 14, 2024 blackout replay:** One-click `Demo: Jan '24 Fog` (`corridor: true`) replays a realistic North India fog wave across all 6 airports (`DEL 50 m`, `ATQ 120 m`, `LKO 250 m`, `IXC 350 m`, `JAI 600 m`, `SXR 2.4 km` clear) and all 10 rail hubs so every speed tier (`50 / 75 / 110 km/h`) and hub status dot can be tested anytime.
- **Technical drawer:** Keeps the main screen calm while tucking the Leaflet OpenStreetMap radar (`opensky.sample_aircraft`), 24h TAF windows, raw METAR/TAF text, interactive AWS pipeline SVG, active alert decision policy trace, and a live **Run 50-Thread Race Test** button (`POST /api/bench/race`) at the bottom.
- **Known limits:** Backup train suggestions are reference corridor timetables (not live NTES GPS), flight checks only look at runway visibility (not crew FDTL or aircraft rotations), and SMS/WhatsApp is skipped in favor of `ntfy.sh`.

## AWS architecture (`infra/template.yaml`)

```mermaid
flowchart LR
  EB["EventBridge (rate 15m)"] --> SCH["Lambda: ingest-scheduler"]
  SCH --> IQ["SQS: ingest-queue (+7d DLQ)"]
  IQ --> W["Lambda: ingest-worker"]
  W --> EXT["aviationweather.gov + Open-Meteo + OpenSky"]
  W --> DDB["DynamoDB (foggate-state)\nstate_epoch + TransactWriteItems"]
  W -->|"CAT shift / replay"| SFN["Step Functions\ntransition-pipeline (retries)"]
  SFN --> B["Lambda: sfn-briefing"]
  B --> POLLY["Amazon Polly (Aditi EN/HI)"]
  POLLY --> S3["S3 (AES256, private, 7d TTL)"]
  SFN --> D["Lambda: sfn-dispatch"]
  D --> AQ["SQS: alert-queue (+7d DLQ)"]
  AQ --> AC["Lambda: alert-consumer"]
  AC --> NTFY["ntfy.sh live phone push"]
  U["Browser"] --> APIGW["API Gateway HTTP API v2"]
  APIGW --> API["Lambda: api"]
  API --> DDB
  CW["CloudWatch DLQ Alarms"] -.-> IQ
  CW -.-> AQ
```

- **EventBridge (`foggate-15m-ingest`):** Runs every 15 minutes and fans out all 6 hubs onto **SQS (`foggate-ingest-queue` + 7-day DLQ)** monitored by a **CloudWatch Alarm (`FogGateIngestDLQAlarm`)**.
- **6 Python 3.12 Lambdas:** API router, scheduler, ingest worker, Step Functions briefing & dispatch steps, and alert consumer (`ReportBatchItemFailures`).
- **DynamoDB (`foggate-state`):** Single table holding `LATEST` hub state and `TS#` history deltas (7-day TTL) with paginated scans. Uses conditional `state_epoch` checks (`ConditionExpression`) to prevent duplicate transition triggers and `TransactWriteItems` (`WATCH#{id}` + `IDEMP#{key}`) for HTTP `409` idempotent watch creation.
- **Step Functions (`foggate-transition-pipeline`):** Runs only on fog category transitions or replay, scoped with least-privilege IAM ARNs and retries around **Amazon Polly (`Aditi`)** SSML generation -> private encrypted **S3** (`AES256`, `PublicAccessBlockConfiguration`, 7-day lifecycle expiry, presigned URLs) -> **SQS (`foggate-alert-queue` + DLQ + `FogGateAlertDLQAlarm`)**.
- **API Gateway HTTP API v2:** Serves the web app and JSON routes.

## Project layout

- `src/foggate/icao_parser.py` - METAR/TAF lexer (`M0050` RVR fix, sub-zero Srinagar temps), CAT classifier, flight corridor + unified flight/rail layover & alert-policy math, SSML builder
- `src/foggate/feeds.py` - Parallel fetchers (`aviationweather.gov`, Open-Meteo 25h hourly visibility/solar radiation, OpenSky circuit breaker) + Jan 14, 2024 replay
- `src/foggate/store.py` - DynamoDB single-table store + SQLite mirror with conditional transition fencing & `TransactWriteItems` idempotency
- `src/foggate/aws_services.py` - Polly `Aditi`, S3 presigning, SQS, Step Functions, and `ntfy.sh` push delivery
- `src/foggate/handlers.py` - HTTP API v2 router, EventBridge scheduler, SQS workers, Step Functions tasks
- `src/foggate/static/index.html` - Bluish-dark winter pixel-art dual diorama (airport + Indian railway station), 3-layer moving fog plumes, 24h IST cards, Leaflet radar & trace
- `api/index.py` & `vercel.json` - Live Vercel Python serverless wrapper sharing the exact same handler
- `infra/template.yaml` & `scripts/deploy_aws.py` - CloudFormation stack and Lambda packager for `ap-southeast-2`
- `scripts/verify_localstack.py` - LocalStack end-to-end verification (DynamoDB conditional fencing, SQS+DLQ, S3)
- `eval/transition_race_bench.py` - 50-thread concurrency benchmark
- `.github/workflows/ci.yml` - GitHub Actions CI (`pytest`, 50-thread race bench, `compileall`, JS `node --check`)
- **`tests/`** - 31 unit and handler tests (`pytest`)

## Verification results

- **`pytest -v`:** 31 passed (METAR/TAF boundaries, sub-zero temps, jet vs regional divergence, flight corridors, connecting flight layover & reported delay policy, 10 rail hubs, rail `HOLD_SILENT`/`WARN_EARLY`/`REBOOK_NOW` transitions across `Live` vs `Stale` freshness, multi-hub corridor Jan '24 replay across 6 airports & 10 rail hubs, destination-side `triggered_by` flight push accuracy, SQS `batchItemFailures` retry on `ntfy` transport failure, corridor-wide watch dispatch, `NDLS -> CNB` watch idempotency & replay dispatch, destination-side `CNB -> NDLS` origin preservation, `VICG -> UMB` live push formatting with backup service note, paginated DynamoDB scans, `FOGGATE_AWS_REGION` health override, and concurrency race endpoint).
- **50-thread race benchmark (`eval/transition_race_bench.py` / `POST /api/bench/race`):** `1` transition lock winner (`49` fenced), `1` watch idempotency winner (`49` duplicates blocked), `passed: true`.
- **Live Vercel verification (`https://foggate.vercel.app`):** `GET /` (`200`), `GET /api/health` (`200`), `GET /api/airports` (`6` live hubs), `GET /api/rail/hubs` (`10` live junctions), and `POST /api/rail/connection` (`200`).
- **Live AWS `ap-southeast-2` verification (Dec 17):** `GET /api/health` (`store_backend: "dynamodb"`), `POST /api/ingest` (`6.85 s`, all 6 live hubs), duplicate `POST /api/watches` (`201` -> `409`), and `POST /api/replay` (`Step Functions SUCCEEDED`, Polly `Aditi` S3 MP3 `167,123` bytes `audio/mpeg`, watch marked `ALERTED`).

## Run locally or deploy

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
pip install "botocore[crt]"

pytest -v
python eval/transition_race_bench.py

# Local preview against live feeds
python scripts/run_local.py
# Open http://127.0.0.1:8000

# Optional: verify DynamoDB fencing, SQS+DLQ, and S3 against LocalStack
python scripts/verify_localstack.py

# Deploy AWS CloudFormation stack (ap-southeast-2)
set AWS_PROFILE=aws-project
set AWS_REGION=ap-southeast-2
python scripts/deploy_aws.py
```

## AI tools used

Built with Antigravity and the AWS Agent Toolkit (`aws/agent-toolkit-for-aws`) for architecture guidance, CloudFormation hygiene, and testing.

## License

MIT - see [LICENSE](LICENSE).
