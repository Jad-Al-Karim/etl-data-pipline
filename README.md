# Real-Time Event-Driven ETL Pipeline

A containerised pipeline that polls a public crypto price API every minute, streams each reading through Kafka and loads it into PostgreSQL.

```
Airflow DAG (every minute) ──► Kafka topic market_data ──► consumer ──► PostgreSQL crypto_prices
   fetch + validate                                           │
                                                              └─ bad messages ──► Kafka topic market_data.dlq
```

* **Extract** – `dags/crypto_dag.py` calls Binance `ticker/price` (timeout, HTTP status and body validated), then publishes one JSON event and waits for the broker's acknowledgement.
* **Load** – `consumer/` reads the topic in consumer group `crypto-db-writer`, writes each row with `INSERT … ON CONFLICT (event_id) DO NOTHING`, and commits the Kafka offset **only after** the database commit.
* There is no transform step; "real-time" means one reading per minute.

Tech stack: Apache Airflow 2.11 (Python 3.11) · Apache Kafka 3.9 (KRaft) · PostgreSQL 15 · Python 3.12 consumer (`kafka-python-ng`, `psycopg2`) · Docker Compose. All image and package versions are pinned.

## Project structure

```
ETL_pipline/                     ← run every command below from this folder
├── docker-compose.yml           services: postgres, broker, kafka-init, kafka-ui, airflow, consumer
├── .env.example  →  .env        credentials (.env is git-ignored; you create it)
├── dags/
│   ├── crypto_dag.py            Airflow DAG `crypto_kafka_pipeline` (schedule: every minute)
│   └── crypto_etl/producer.py   fetch price → validate → publish to Kafka (unit-tested, no Airflow import)
├── consumer/                    Kafka → PostgreSQL loader (own Dockerfile, pinned requirements)
│   └── app/{main,db,events}.py  main loop + DLQ · DB access + migrations runner · message validation
├── migrations/                  numbered SQL migrations, applied automatically by the consumer
├── airflow/                     Dockerfile + requirements for the Airflow image
├── tests/{unit,integration}/    pytest suites
└── .github/workflows/ci.yml     CI definition (not yet run on GitHub)
```

## Prerequisites

| Need | Why | Check |
|---|---|---|
| Docker with Compose v2 (Docker Desktop on Windows/macOS, or Docker Engine + compose plugin on Linux) | runs everything | `docker compose version` prints a version (tested with Docker 29.9.2, Compose 5.6.1) |
| about 4 GB RAM available to Docker | measured: Airflow ≈ 2.1 GB, Kafka ≈ 0.3 GB, Kafka UI ≈ 0.3 GB | Docker Desktop → Settings → Resources |
| Outbound internet | pulling images, and `api.binance.com` for prices | `curl -s "https://api.binance.com/api/v3/ticker/price?symbol=BTCUSDT"` prints `{"symbol":"BTCUSDT","price":"…"}`. **Binance blocks some regions (e.g. US IPs, HTTP 451)**; there the DAG task fails visibly and no prices arrive. |
| Free host ports 8080, 8081, 9092 (all bound to 127.0.0.1) | Kafka UI, Airflow UI, Kafka | compose error `port is already allocated` = one is taken |
| Python 3.12 (optional) | only to run the automated tests | `python --version` |

Windows note: the commands work in PowerShell and Git Bash. In **Git Bash**, prefix commands that contain a `/opt/...` path with `MSYS_NO_PATHCONV=1` (otherwise Git Bash rewrites the path), e.g. `MSYS_NO_PATHCONV=1 docker compose exec broker /opt/kafka/bin/…`.

## Step-by-step: from a fresh clone to a running pipeline

Every command is run **in the project folder** (the one containing `docker-compose.yml`) unless stated otherwise.

### 1. Create `.env`

```bash
cp .env.example .env            # PowerShell: Copy-Item .env.example .env
```
Edit `.env` and replace `POSTGRES_PASSWORD=change-me` with your own password. `.env` is git-ignored — never commit it. `POSTGRES_USER` / `POSTGRES_DB` may stay as they are. `KAFKA_CLUSTER_ID` may stay; to generate your own: `docker run --rm apache/kafka:3.9.2 /opt/kafka/bin/kafka-storage.sh random-uuid`.

* **Success:** `docker compose config -q` prints nothing and exits 0.
* **Failure:** `required variable POSTGRES_PASSWORD is missing a value: copy .env.example to .env` → `.env` is missing or the variable is empty.
* **Important:** PostgreSQL reads `POSTGRES_PASSWORD` only when it first creates its volume. If you change the password later, the consumer logs `PostgreSQL not ready … password authentication failed` forever — put the old password back, or reset the data (step 11).

### 2. Build the images

```bash
docker compose build
```
Builds `crypto-etl-airflow:local` and `crypto-etl-consumer:local`. The first run downloads base images (minutes); later runs take seconds.
* **Success:** ends with `Image crypto-etl-airflow:local Built` and `Image crypto-etl-consumer:local Built`.
* **Failure:** `failed to copy … connection aborted` = network problem while pulling; re-run the command (finished layers are kept).

### 3. Start everything

```bash
docker compose up -d --wait
```
Starts all services in dependency order (postgres + broker → `kafka-init` creates the topics → airflow, consumer) and waits until they are healthy. Measured: about 50 s with cached images.
* **Success:** the output ends with `crypto-etl-postgres-1 Healthy`, `crypto-etl-broker-1 Healthy`, `crypto-etl-kafka-init-1 Exited` (a one-shot job; it should exit), `crypto-etl-consumer-1 Healthy`, `crypto-etl-airflow-1 Healthy`, and the command exits 0.
* **Failure:** `container … is unhealthy` or `dependency failed to start` → `docker compose logs <that service>` (see Troubleshooting).

### 4. Verify service health

```bash
docker compose ps
```
Expected (PostgreSQL deliberately has no host port):
```
SERVICE    STATUS                   PORTS
airflow    Up 2 minutes (healthy)   127.0.0.1:8081->8080/tcp
broker     Up 2 minutes (healthy)   127.0.0.1:9092->9092/tcp
consumer   Up 2 minutes (healthy)
kafka-ui   Up 2 minutes             127.0.0.1:8080->8080/tcp
postgres   Up 2 minutes (healthy)   5432/tcp
```
(`kafka-init` is not listed because it has finished.) **Failure:** any `(unhealthy)`, `Restarting`, or `Exited` other than kafka-init.

Check the topics:
```bash
docker compose exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:19092 --list
```
Expected: `__consumer_offsets`, `market_data`, `market_data.dlq`. (Topic auto-creation is off; `kafka-init` creates the two data topics.)

### 5. Open Airflow

URL: http://localhost:8081 · user `admin` · the password is generated on first start:
```bash
docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt
```
* **Success:** prints one 16-character line; http://localhost:8081/login/ answers HTTP 200, and after login the DAG list shows `crypto_kafka_pipeline`.
* **Failure:** `No such file` → first-time start-up has not finished; wait a minute. A refused connection → `docker compose ps airflow`.

### 6. Verify the DAG is running

The DAG is created **unpaused** and runs every minute; the first run starts within about a minute of Airflow becoming ready.
```bash
docker compose exec airflow airflow dags list-runs -d crypto_kafka_pipeline
```
Ignore the `setup plugin …` INFO lines. **Success:** a table of runs with `state` = `success` and run ids like `scheduled__2026-12-13T11:26:00+00:00`. **Failure:** `failed` rows → Airflow UI → DAG → Grid → task → Logs. `PriceFetchError … 451` = price API blocked in your region; `NoBrokersAvailable` = Kafka is down.

### 7. Verify messages are produced to Kafka

```bash
docker compose exec broker /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker:19092 --topic market_data --from-beginning --max-messages 2 --timeout-ms 8000
```
Runs a throw-away console consumer inside the broker container (no consumer group, so it does not disturb the loader). **Success:**
```
{"event_id": "BTCUSDT:2026-12-13T11:26:00+00:00", "symbol": "BTCUSDT", "price": "47788.79000000", "recorded_at": "2026-12-13T11:27:24.372741+00:00"}
{"event_id": "BTCUSDT:2026-12-13T11:27:00+00:00", …}
Processed a total of 2 messages
```
**Failure:** `Processed a total of 0 messages` → no successful DAG run yet (step 6). You can also browse the topic in Kafka UI: http://localhost:8080 → Topics → market_data → Messages.

### 8. Verify rows reach PostgreSQL

```bash
docker compose exec postgres psql -U crypto_user -d crypto_db -c "select id, event_id, symbol, price, recorded_at from crypto_prices order by id desc limit 5"
```
Runs `psql` inside the postgres container (local socket, no password prompt). **Success:**
```
 id |             event_id              | symbol  |     price      |          recorded_at
----+-----------------------------------+---------+----------------+-------------------------------
  3 | BTCUSDT:2026-12-13T11:28:00+00:00 | BTCUSDT | 47823.15000000 | 2026-12-13 11:29:04.394545+00
```
and the count grows by one per minute (`… -c "select count(*) from crypto_prices"`). **Failure:** `relation "crypto_prices" does not exist` → the consumer has not applied migrations (`docker compose logs consumer`).

More checks:
```bash
docker compose exec postgres psql -U crypto_user -d crypto_db -c "select * from schema_migrations"     # 001, 002, 003 listed
docker compose exec postgres psql -U crypto_user -d crypto_db -c "select event_id, count(*) from crypto_prices group by 1 having count(*) > 1"   # must return 0 rows
docker compose exec broker /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker:19092 --describe --group crypto-db-writer
```
In the last one, `LAG 0` = everything read has been stored; a lag that keeps growing means the consumer is stuck (check its log).

### 9. Inspect logs

```bash
docker compose logs consumer --tail 20      # add -f to follow
docker compose logs airflow --tail 50
docker compose logs broker --tail 50
```
Healthy consumer log:
```
INFO consumer: Listening on market_data (group crypto-db-writer)
INFO consumer: Saved BTCUSDT:2026-12-13T11:26:00+00:00 (offset 0)
```
Benign: a few `WARNING kafka.coordinator: Marking the coordinator dead … NotCoordinatorForGroupError` lines at start-up (the broker has not loaded the group yet), and one `ERROR kafka.consumer.fetcher: Fetch … Cancelled` line right after `Shutting down` when the consumer is stopped. Needs attention: `Transient failure … retrying in Ns` (DB or Kafka unreachable; it retries by itself) and `Poison message … -> dead-letter topic` (see step 10).

### 10. Look at rejected (dead-letter) messages

```bash
docker compose exec broker /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker:19092 --topic market_data.dlq --from-beginning --timeout-ms 8000 --property print.headers=true
```
**Success:** with no bad messages it prints only `Processed a total of 0 messages`. A rejected message appears with headers `error:<reason>,source_topic:…,source_partition:…,source_offset:…` followed by the **original bytes**, so it can be inspected and, once corrected, re-published to `market_data`.

### 11. Stop, restart, keep or reset data

| Goal | Command | Effect |
|---|---|---|
| Stop, keep all data | `docker compose down` | removes containers/network; volumes `pgdata`, `kafkadata`, `airflow_home` stay |
| Start again | `docker compose up -d --wait` | continues where it stopped (rows, offsets, Airflow history, admin password) |
| Pause without removing | `docker compose stop` / `docker compose start` | |
| Restart one service | `docker compose restart consumer` | resumes from its committed offset; no duplicates |
| Rebuild after code changes | `docker compose up -d --build --wait` | |
| **Reset everything (deletes all stored data)** | `docker compose down -v` | removes this project's volumes only; the next `up` is a fresh install |

After `down -v` the next start re-creates the database and topics and generates a **new** Airflow admin password. Deleted rows are not recoverable.

Backup: `docker compose exec -T postgres pg_dump -U crypto_user crypto_db > backup.sql`. Restore into an empty database: `docker compose exec -T postgres psql -U crypto_user -d <db> < backup.sql` (a dump/restore round trip was verified: 468 → 468 rows).

## Bringing data over from the first version of this project

The first version stored data in an anonymous Docker volume, in a table `crypto_prices(id, currency, price_usd, recorded_at BIGINT)`. The new stack has its own volume, so old rows are not seen automatically. To bring them over **without losing rows** (this only reads from the old container):

```bash
docker start crypto_pipline-postgres-1                                   # old container; name may differ: docker ps -a
docker exec crypto_pipline-postgres-1 pg_dump -U crypto_user -d crypto_db --no-owner > legacy.sql
docker stop crypto_pipline-postgres-1
docker compose up -d --wait postgres                                     # ONLY postgres: the consumer would create the new table first
docker compose exec -T postgres psql -U crypto_user -d crypto_db < legacy.sql
docker compose up -d --wait                                              # the consumer applies migrations 002/003 to the restored table
```
Migration `002` renames/converts columns and gives every old row an `event_id`; rows that old consumer restarts had duplicated keep a `legacy-dup:<id>` id and stay visible. Nothing is deleted. It **aborts without changing anything** if the old table holds a currency other than `Bitcoin`. This path was verified on a copy of the real original database (468 rows → 468 rows, identical content checksum).

## Data model

`crypto_prices(id, event_id UNIQUE, symbol, price NUMERIC, recorded_at TIMESTAMPTZ)`

* `symbol` is the exchange pair (`BTCUSDT`); `price` is in **USDT**, kept exactly as the API sent it (no float rounding).
* `recorded_at` is when the price was **fetched**; the API provides no exchange event time.
* `event_id` = `<symbol>:<Airflow logical date>`. The logical date is the same on every retry of a task run, so retries cannot create duplicate rows.
* A CHECK constraint (`price > 0`, non-null price and time) makes the database refuse invalid new rows. It was added `NOT VALID`, so rows from the first version are neither scanned nor changed.

**Migrations** are plain SQL files in `migrations/` (`001` original schema, `002` event ids + types, `003` checks). The consumer applies unapplied ones in name order at start-up, each file in one transaction (a failure rolls the whole file back and stops the consumer with the error), recorded in `schema_migrations`, guarded by a PostgreSQL advisory lock so two consumers cannot migrate at once. Re-running is a no-op. To add one, create `migrations/004_<name>.sql` and rebuild the consumer (`docker compose up -d --build consumer`).

## Failure handling

| Situation | Behaviour |
|---|---|
| Consumer restarts / crashes | Resumes from the committed offset; any re-delivered message is skipped by `event_id`. |
| Malformed message, invalid price, NUL bytes, over-deep JSON, or a row PostgreSQL rejects | Copied to `market_data.dlq` (original bytes + `error`, `source_offset` headers), then the offset is committed. Nothing is silently dropped and the consumer does not crash. |
| PostgreSQL / Kafka unavailable | Offset is not committed; the same message is retried with exponential backoff (1 s → 30 s) and connections are re-established. Nothing is lost. |
| Unknown database error (e.g. permissions) | Treated as temporary: retried forever with backoff and logged; nothing is lost, but nothing progresses until it is fixed. |
| Price API timeout, HTTP error, or unusable body | The Airflow task fails (2 retries, 30 s apart) and nothing is published. |
| Kafka does not acknowledge a send | The task fails instead of logging success. |
| `docker stop` / SIGTERM | The consumer finishes the record in hand, commits it and exits 0 (measured ≈ 2 s). |
| Airflow killed / host crash | The stale web-server pid file is removed at start-up and the container returns to healthy. |

`restart: unless-stopped` is safe because a poison message goes to the DLQ instead of crashing the consumer. Health checks: consumer = main loop active in the last 60 s; Airflow = `/health`; Postgres = `pg_isready`; broker = Kafka API answers.

## Security notes

* No credentials in the repository: `.env` (git-ignored) supplies them and compose refuses to start without them. `.dockerignore` keeps `.env`, `.git` and `.venv` out of image build contexts.
* PostgreSQL is not published on the host. Kafka, Kafka UI and Airflow are bound to `127.0.0.1` only. **Kafka UI has no login and Kafka is plaintext** — fine on localhost; do not expose these ports.
* The consumer runs as a non-root user. Images are pinned to exact versions.
* The first version of this project had the password `crypto_password` hard-coded in `consumer.py` and `docker-compose.yml`; that value remains in git history. Do not reuse it for anything real.

## Development and tests

```bash
python -m venv .venv
.venv/Scripts/pip install -r requirements-dev.txt          # Linux/macOS: .venv/bin/pip
.venv/Scripts/python -m pytest                              # 55 unit tests, no Docker, ~2 s
.venv/Scripts/python -m pytest -m integration -v            # 21 tests, needs Docker + .env; ~6 min; starts the stack itself
```
The integration suite drives the real stack: health and topics, no Postgres host port, Kafka→Postgres flow, DAG loading, a real scheduled DAG run, Airflow task run and retry idempotency, price-API failure, Airflow UI login (right and wrong password), consumer restart and full-topic replay without duplicates, poison messages (garbage, invalid price, NUL byte) → DLQ without a crash, PostgreSQL outage and recovery, Kafka broker restart, persistence across `down`/`up`, graceful SIGTERM shutdown, upgrade of a legacy database (incl. NULLs and duplicates), migration idempotency, a failing migration rolling back, the DB-level CHECK, and Airflow recovery after `docker kill`. The scheduled-run test needs the price API to be reachable.

## Known limitations

* Single Kafka broker and partition, SQLite-backed `airflow standalone`: suited to local use and demos, not production.
* If the stack is down for a while, Airflow does not backfill the missed minutes (`catchup=False`); the API only offers the current price.
* Kafka is pinned to the 3.9 line; Kafka 4.x was not tested with the `kafka-python-ng` client.
* The CI workflow has not been run on GitHub; its integration job calls Binance from a GitHub runner, which may be blocked (HTTP 451).

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `required variable … is missing a value` | create `.env` (step 1) |
| `port is already allocated` | another program uses 8080/8081/9092; stop it |
| consumer log: `PostgreSQL not ready … password authentication failed` | `.env` password differs from the one the volume was created with (step 1) |
| Airflow UI refuses connections although `docker compose ps` shows it up | wait up to ~90 s after start; otherwise `docker compose logs airflow`, and `docker compose up -d --wait airflow` re-creates it (stale pid files are cleared automatically) |
| DAG runs `failed` with `PriceFetchError … 451` | Binance blocks your region/IP; set `PRICE_API_URL=<compatible endpoint>` in `.env` and run `docker compose up -d` |
| Rows stop arriving, lag grows | `docker compose logs consumer --tail 50`: `Transient failure` = DB/Kafka unreachable (self-heals); `Poison message` = see the DLQ (step 10) |
| Airflow password changed | expected after `down -v`; re-read it (step 5) |
