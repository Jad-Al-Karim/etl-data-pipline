"""Integration tests against the real Docker stack.

Run with:  pytest -m integration -v       (needs `.env` and a Docker daemon)
They start the stack themselves (`docker compose up -d --wait`) and use unique
event ids, so they can be re-run against a stack that already holds data.
"""
import json
import pathlib
import subprocess
import time
import uuid

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[2]
pytestmark = pytest.mark.integration
PG = ["psql", "-U", "crypto_user", "-d", "crypto_db", "-tA"]
KAFKA_BIN = "/opt/kafka/bin"


def dc(*args, check=True, stdin=None, timeout=300):
    r = subprocess.run(["docker", "compose", *args], cwd=ROOT, capture_output=True, text=True,
                       input=stdin, timeout=timeout)
    if check and r.returncode != 0:
        raise AssertionError(f"docker compose {' '.join(args)} failed:\n{r.stdout}\n{r.stderr}")
    return r


def sql(query, db="crypto_db"):
    cmd = ["psql", "-U", "crypto_user", "-d", db, "-tA", "-c", query]
    return dc("exec", "-T", "postgres", *cmd).stdout.strip()


def airflow_json(*args):
    """Run an `airflow ... --output json` command. Airflow 2.11 prints `setup plugin ...` INFO
    lines on stdout before the JSON, so take the line that actually is the JSON array."""
    out = dc("exec", "-T", "airflow", "airflow", *args, "--output", "json", check=False).stdout
    for line in reversed(out.splitlines()):
        if line.startswith("["):
            return json.loads(line)
    return []


def wait_for(predicate, timeout=90, interval=2, what="condition"):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = predicate()
            if last:
                return last
        except AssertionError as exc:  # e.g. postgres briefly unavailable
            last = exc
        time.sleep(interval)
    raise AssertionError(f"timed out waiting for {what} (last: {last})")


def event(event_id=None, price="123.45"):
    return {"event_id": event_id or f"TEST:{uuid.uuid4()}", "symbol": "TESTUSDT", "price": price,
            "recorded_at": "2026-01-01T00:00:00+00:00"}


def produce(*lines, topic="market_data"):
    payload = "\n".join(l if isinstance(l, str) else json.dumps(l) for l in lines) + "\n"
    dc("exec", "-T", "broker", f"{KAFKA_BIN}/kafka-console-producer.sh",
       "--bootstrap-server", "broker:19092", "--topic", topic, stdin=payload)


def count(event_id):
    return int(sql(f"select count(*) from crypto_prices where event_id = '{event_id}'"))


def lag():
    out = dc("exec", "-T", "broker", f"{KAFKA_BIN}/kafka-consumer-groups.sh", "--bootstrap-server",
             "broker:19092", "--describe", "--group", "crypto-db-writer").stdout
    for line in out.splitlines():
        parts = line.split()
        if len(parts) >= 6 and parts[1] == "market_data":
            return int(parts[5]) if parts[5].isdigit() else None
    return None


def consumer_state():
    return json.loads(subprocess.run(
        ["docker", "inspect", dc("ps", "-q", "consumer").stdout.strip()],
        capture_output=True, text=True).stdout)[0]["State"]


def restart_count():
    cid = dc("ps", "-q", "consumer").stdout.strip()
    return int(subprocess.run(["docker", "inspect", "--format", "{{.RestartCount}}", cid],
                              capture_output=True, text=True).stdout.strip())


def dlq_messages(n, timeout_ms=15000):
    out = dc("exec", "-T", "broker", f"{KAFKA_BIN}/kafka-console-consumer.sh", "--bootstrap-server",
             "broker:19092", "--topic", "market_data.dlq", "--from-beginning", "--max-messages", str(n),
             "--timeout-ms", str(timeout_ms), "--property", "print.headers=true", check=False).stdout
    return out


@pytest.fixture(scope="module", autouse=True)
def stack():
    assert (ROOT / ".env").exists(), "copy .env.example to .env first"
    dc("up", "-d", "--build", "--wait", timeout=900)
    wait_for(lambda: lag() == 0, what="consumer caught up")
    yield


def test_all_services_healthy_and_topics_exist():
    topics = dc("exec", "-T", "broker", f"{KAFKA_BIN}/kafka-topics.sh", "--bootstrap-server",
                "broker:19092", "--list").stdout.split()
    assert {"market_data", "market_data.dlq"} <= set(topics)
    assert "healthy" in dc("ps", "consumer", "--format", "{{.Status}}").stdout


def test_no_host_port_for_postgres():
    assert dc("port", "postgres", "5432", check=False).stdout.strip() in ("", ":0")  # unpublished


def test_message_flows_kafka_to_postgres():
    ev = event()
    produce(ev)
    wait_for(lambda: count(ev["event_id"]) == 1, what="row to appear")
    assert sql(f"select price from crypto_prices where event_id='{ev['event_id']}'") == "123.45"


def test_airflow_dag_loads_unpaused_without_import_errors():
    assert "No data found" in dc("exec", "-T", "airflow", "airflow", "dags", "list-import-errors").stdout  # i.e. no import errors
    dag = next(d for d in airflow_json("dags", "list") if d["dag_id"] == "crypto_kafka_pipeline")
    assert dag["is_paused"] in (False, "False")


def test_airflow_task_runs_and_is_idempotent_on_retry():
    logical = "2020-01-01T00:00:00+00:00"
    event_id = f"BTCUSDT:{logical}"
    for _ in range(2):  # the same logical date twice == a task retry
        r = dc("exec", "-T", "airflow", "airflow", "tasks", "test", "crypto_kafka_pipeline",
               "fetch_api_and_produce_to_kafka", logical)
        assert "Delivered BTCUSDT" in r.stdout + r.stderr
    wait_for(lambda: count(event_id) == 1, what="airflow event stored")
    time.sleep(5)
    assert count(event_id) == 1, "retry created a duplicate row"


def test_api_error_fails_the_task_instead_of_publishing():
    r = dc("exec", "-T", "-e", "PRICE_API_URL=http://127.0.0.1:1/none", "airflow", "airflow", "tasks",
           "test", "crypto_kafka_pipeline", "fetch_api_and_produce_to_kafka", "2020-01-02T00:00:00+00:00",
           check=False)
    assert r.returncode != 0
    assert "PriceFetchError" in r.stdout + r.stderr
    time.sleep(3)
    assert count("BTCUSDT:2020-01-02T00:00:00+00:00") == 0


def test_consumer_restart_creates_no_duplicates_and_commits_offsets():
    ev = event()
    produce(ev)
    wait_for(lambda: count(ev["event_id"]) == 1)
    wait_for(lambda: lag() == 0, what="offsets committed")
    before = int(sql("select count(*) from crypto_prices where event_id like 'TEST:%'"))
    dc("restart", "consumer")
    wait_for(lambda: "healthy" in dc("ps", "consumer", "--format", "{{.Status}}").stdout)
    time.sleep(10)
    assert int(sql("select count(*) from crypto_prices where event_id like 'TEST:%'")) == before
    assert sql("select count(*) from (select event_id from crypto_prices group by 1 having count(*)>1) d") == "0"


def test_full_replay_from_earliest_is_idempotent():
    wait_for(lambda: lag() == 0)
    before = int(sql("select count(*) from crypto_prices where event_id like 'TEST:%'"))
    dc("stop", "consumer")
    dc("exec", "-T", "broker", f"{KAFKA_BIN}/kafka-consumer-groups.sh", "--bootstrap-server", "broker:19092",
       "--group", "crypto-db-writer", "--topic", "market_data", "--reset-offsets", "--to-earliest", "--execute")
    dc("start", "consumer")
    wait_for(lambda: lag() == 0, what="replay finished")
    assert int(sql("select count(*) from crypto_prices where event_id like 'TEST:%'")) == before
    assert "Duplicate, skipped" in dc("logs", "consumer").stdout, "replay did not actually re-read messages"
    assert sql("select count(*) from (select event_id from crypto_prices group by 1 having count(*)>1) d") == "0"


def test_poison_messages_go_to_dlq_and_consumer_keeps_running():
    restarts_before = restart_count()
    marker = uuid.uuid4().hex
    good_before, good_after = event(), event()
    produce(good_before, f"garbage {marker}", json.dumps({"unexpected": marker}),
            json.dumps({**event(), "price": f"-{marker[:3]}"}), good_after)
    wait_for(lambda: count(good_after["event_id"]) == 1, what="valid message after poison")
    assert count(good_before["event_id"]) == 1
    wait_for(lambda: lag() == 0)
    out = dlq_messages(10)
    assert marker in out and "error:" in out and "source_offset" in out
    assert out.count(marker) >= 2 and f"-{marker[:3]}" in out  # all three poison messages are in the DLQ
    state = consumer_state()
    assert state["Running"] and restart_count() == restarts_before, "consumer crashed on a poison message"


def test_database_outage_and_recovery_loses_nothing():
    during, after_up = event(), event()
    dc("stop", "postgres")
    try:
        produce(during)
        time.sleep(8)
        state = consumer_state()
        assert state["Running"], "consumer must survive a database outage"
    finally:
        dc("start", "postgres")
    wait_for(lambda: "healthy" in dc("ps", "postgres", "--format", "{{.Status}}").stdout, what="postgres")
    wait_for(lambda: count(during["event_id"]) == 1, timeout=120, what="message sent during outage")
    produce(after_up)
    wait_for(lambda: count(after_up["event_id"]) == 1)
    assert sql("select count(*) from (select event_id from crypto_prices group by 1 having count(*)>1) d") == "0"


def test_data_persists_across_down_and_up():
    ev = event()
    produce(ev)
    wait_for(lambda: count(ev["event_id"]) == 1)
    dc("down")  # no -v: volumes are kept
    dc("up", "-d", "--wait", timeout=900)
    wait_for(lambda: count(ev["event_id"]) == 1, what="row after down/up")
    wait_for(lambda: lag() == 0)


LEGACY_DDL = ("CREATE TABLE crypto_prices (id SERIAL PRIMARY KEY, currency VARCHAR(50), "
              "price_usd NUMERIC, recorded_at BIGINT);")


def migrate(db):
    """Run the consumer's own migration code against database *db*."""
    return dc("run", "--rm", "--no-deps", "--entrypoint", "python", "consumer", "-c",
              "import os; from app.db import connect, run_migrations; "
              f"dsn=f\"dbname={db} user={{os.environ['POSTGRES_USER']}} password={{os.environ['POSTGRES_PASSWORD']}} host=postgres\"; "
              "c=connect(dsn); run_migrations(c,'/app/migrations'); c.close(); print('MIGRATED')", check=False)


def fresh_db(name, ddl=""):
    sql(f"DROP DATABASE IF EXISTS {name}", db="postgres")
    sql(f"CREATE DATABASE {name}", db="postgres")
    if ddl:
        sql(ddl, db=name)


def test_upgrade_from_original_schema_keeps_all_rows():
    """Legacy table (as created by the first version, incl. restart duplicates and NULLs) -> migrated, nothing deleted."""
    fresh_db("legacy_test", LEGACY_DDL +
             "INSERT INTO crypto_prices (currency, price_usd, recorded_at) VALUES "
             "('Bitcoin', 60000.5, 1700000000000), ('Bitcoin', 60000.5, 1700000000000), ('Bitcoin', 61000, 1700000060000),"
             "('Bitcoin', NULL, NULL), ('Bitcoin', 5, NULL)")
    r = migrate("legacy_test")
    assert "MIGRATED" in r.stdout, r.stderr
    assert sql("select count(*) from crypto_prices", db="legacy_test") == "5"           # no row lost
    assert sql("select count(distinct event_id) from crypto_prices", db="legacy_test") == "5"
    assert sql("select event_id from crypto_prices where id=1", db="legacy_test") == "BTCUSDT:legacy:1700000000000"
    assert sql("select event_id from crypto_prices where id=2", db="legacy_test") == "legacy-dup:2"
    assert sql("select event_id from crypto_prices where id in (4,5) order by id", db="legacy_test") == "legacy-dup:4\nlegacy-dup:5"
    assert sql("select to_char(recorded_at at time zone 'utc','YYYY-MM-DD HH24:MI:SS') from crypto_prices where id=3",
               db="legacy_test") == "2023-11-14 22:14:20"
    assert sql("select count(*) from crypto_prices where price is null", db="legacy_test") == "1"  # NULLs kept as they were
    sql("DROP DATABASE legacy_test", db="postgres")


def test_migrations_are_idempotent_and_incremental():
    fresh_db("mig_test", LEGACY_DDL + "INSERT INTO crypto_prices (currency, price_usd, recorded_at) VALUES ('Bitcoin', 1, 1700000000000)")
    assert "MIGRATED" in migrate("mig_test").stdout
    snapshot = sql("select md5(string_agg(event_id||price||recorded_at, ',' order by id)) from crypto_prices", db="mig_test")
    applied = sql("select string_agg(version, ',' order by version) from schema_migrations", db="mig_test")
    assert "MIGRATED" in migrate("mig_test").stdout                                  # second run: no-op
    assert sql("select string_agg(version, ',' order by version) from schema_migrations", db="mig_test") == applied
    assert sql("select md5(string_agg(event_id||price||recorded_at, ',' order by id)) from crypto_prices", db="mig_test") == snapshot
    # A database that already has 001+002 (an earlier release) gets only the newer migration.
    sql("ALTER TABLE crypto_prices DROP CONSTRAINT crypto_prices_price_positive;"
        "DELETE FROM schema_migrations WHERE version LIKE '003%'", db="mig_test")
    assert "MIGRATED" in migrate("mig_test").stdout
    assert sql("select count(*) from pg_constraint where conname='crypto_prices_price_positive'", db="mig_test") == "1"
    sql("DROP DATABASE mig_test", db="postgres")


def test_failed_migration_rolls_back_completely_and_is_retryable():
    fresh_db("mig_fail", LEGACY_DDL + "INSERT INTO crypto_prices (currency, price_usd, recorded_at) VALUES "
             "('Bitcoin', 1, 1700000000000), ('Ethereum', 2, 1700000000001)")
    before = sql("select md5(string_agg(currency||price_usd||recorded_at, ',' order by id)) from crypto_prices", db="mig_fail")
    r = migrate("mig_fail")
    assert "MIGRATED" not in r.stdout and "refusing to drop" in r.stderr
    # Migration 002 ran inside one transaction: the table is exactly as it was, and 002 is not recorded.
    assert sql("select string_agg(column_name, ',' order by ordinal_position) from information_schema.columns "
               "where table_name='crypto_prices'", db="mig_fail") == "id,currency,price_usd,recorded_at"
    assert sql("select md5(string_agg(currency||price_usd||recorded_at, ',' order by id)) from crypto_prices", db="mig_fail") == before
    assert sql("select count(*) from schema_migrations where version like '002%'", db="mig_fail") == "0"
    sql("DELETE FROM crypto_prices WHERE currency='Ethereum'", db="mig_fail")        # operator fixes the data
    assert "MIGRATED" in migrate("mig_fail").stdout                                  # retry succeeds
    sql("DROP DATABASE mig_fail", db="postgres")


def test_database_itself_rejects_invalid_rows():
    r = dc("exec", "-T", "postgres", "psql", "-U", "crypto_user", "-d", "crypto_db", "-c",
           "insert into crypto_prices (event_id, symbol, price, recorded_at) values ('CHK:1','X',-1,now())", check=False)
    assert r.returncode != 0 and "crypto_prices_price_positive" in r.stderr
    assert count("CHK:1") == 0


def test_nul_character_message_is_dead_lettered_not_a_crash_loop():
    restarts_before = restart_count()
    marker = uuid.uuid4().hex
    # Raw JSON text containing the 6-character escape sequence backslash-u-0-0-0-0: decodes to a NUL.
    bad = ('{"event_id": "NUL:\\u0000' + marker + '", "symbol": "TESTUSDT", "price": "1", '
           '"recorded_at": "2026-01-01T00:00:00+00:00"}')
    after = event()
    produce(bad, after)
    wait_for(lambda: count(after["event_id"]) == 1, what="valid message after NUL poison")
    assert marker in dlq_messages(50)
    assert consumer_state()["Running"] and restart_count() == restarts_before


def test_kafka_broker_restart_recovers_without_loss_or_duplicates():
    before_ev, after_ev = event(), event()
    produce(before_ev)
    wait_for(lambda: count(before_ev["event_id"]) == 1)
    dc("restart", "broker")
    wait_for(lambda: "healthy" in dc("ps", "broker", "--format", "{{.Status}}").stdout, timeout=180, what="broker")
    wait_for(lambda: dc("exec", "-T", "broker", f"{KAFKA_BIN}/kafka-topics.sh", "--bootstrap-server",
                        "broker:19092", "--list", check=False).returncode == 0, timeout=120, what="broker api")
    produce(after_ev)
    wait_for(lambda: count(after_ev["event_id"]) == 1, timeout=180, what="message after broker restart")
    assert count(before_ev["event_id"]) == 1
    assert consumer_state()["Running"]
    assert sql("select count(*) from (select event_id from crypto_prices group by 1 having count(*)>1) d") == "0"


def test_airflow_scheduler_runs_the_dag_successfully():
    """A real scheduled run (not `tasks test`): needs outbound access to the price API."""
    def success():
        return [r for r in airflow_json("dags", "list-runs", "-d", "crypto_kafka_pipeline")
                if r["state"] == "success" and r["run_id"].startswith("scheduled__")]
    runs = wait_for(success, timeout=240, interval=10, what="a successful scheduled DAG run")
    assert runs
    assert int(sql("select count(*) from crypto_prices where event_id like 'BTCUSDT:20%'")) >= 1


def test_graceful_shutdown_on_sigterm_exit_code_zero():
    wait_for(lambda: lag() == 0)
    cid = dc("ps", "-q", "consumer").stdout.strip()
    t0 = time.time()
    dc("stop", "consumer")
    elapsed = time.time() - t0
    info = json.loads(subprocess.run(["docker", "inspect", cid], capture_output=True, text=True).stdout)[0]["State"]
    logs = dc("logs", "consumer", "--tail", "20").stdout
    dc("start", "consumer")
    assert info["ExitCode"] == 0 and not info["OOMKilled"], info
    assert elapsed < 9, f"consumer needed {elapsed:.1f}s to stop (SIGKILL fallback is at 10s)"
    assert "Shutting down" in logs
    wait_for(lambda: "healthy" in dc("ps", "consumer", "--format", "{{.Status}}").stdout, what="consumer healthy again")


def test_airflow_ui_login_works_with_generated_admin_password():
    import re
    import requests
    pw = dc("exec", "-T", "airflow", "cat", "/opt/airflow/standalone_admin_password.txt").stdout.strip()
    assert pw
    s = requests.Session()
    page = s.get("http://127.0.0.1:8081/login/", timeout=15)
    token = re.search(r'name="csrf_token"[^>]*value="([^"]+)"', page.text).group(1)
    r = s.post("http://127.0.0.1:8081/login/", data={"username": "admin", "password": pw, "csrf_token": token},
               timeout=15, allow_redirects=True)
    assert r.status_code == 200 and "crypto_kafka_pipeline" in r.text, "login failed or DAG not listed"
    s2 = requests.Session()                                   # fresh session: wrong password must not log in
    page2 = s2.get("http://127.0.0.1:8081/login/", timeout=15)
    token2 = re.search(r'name="csrf_token"[^>]*value="([^"]+)"', page2.text).group(1)
    bad = s2.post("http://127.0.0.1:8081/login/", data={"username": "admin", "password": "wrong", "csrf_token": token2},
                  timeout=15)
    assert "crypto_kafka_pipeline" not in bad.text and "Invalid login" in bad.text


def test_airflow_recovers_after_hard_kill_with_stale_pid_file():
    """Regression: a SIGKILLed Airflow left airflow-webserver.pid in the volume and the UI never came back."""
    assert dc("exec", "-T", "airflow", "test", "-f", "/opt/airflow/airflow-webserver.pid", check=False).returncode == 0
    cid = dc("ps", "-q", "airflow").stdout.strip()
    subprocess.run(["docker", "kill", cid], check=True, capture_output=True)
    dc("up", "-d", "--wait", "airflow", timeout=600)             # raises if the container never becomes healthy
    out = dc("exec", "-T", "airflow", "curl", "-fsS", "http://localhost:8080/health").stdout
    assert json.loads(out)["metadatabase"]["status"] == "healthy"
