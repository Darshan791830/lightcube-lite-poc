"""MariaDB access plus the lane / job schema (a cut-down LiteKube model).

lc_lane      one row per member|customer (and type). is_open/owner/heartbeat = the lane claim.
lc_lane_task one row per lane turn: which task slot held the lane, when, files done.
lc_job       one row per file / API push.
lc_run       one row per demo run (opened when work arrives on an idle system, closed when drained).
lc_scale     manager's scaling decisions over time (active lanes -> desired tasks).
"""
import time
import pymysql
from . import config

SCHEMA_VERSION = 3

SCHEMA = [
    """CREATE TABLE IF NOT EXISTS lc_meta (k VARCHAR(50) PRIMARY KEY, v VARCHAR(200))""",
    """CREATE TABLE IF NOT EXISTS lc_run (
        run_id      INT AUTO_INCREMENT PRIMARY KEY,
        opened_at   DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
        closed_at   DATETIME(3) NULL
    ) ENGINE=InnoDB""",
    """CREATE TABLE IF NOT EXISTS lc_lane (
        lane_id       INT AUTO_INCREMENT PRIMARY KEY,
        lane_key      VARCHAR(200) NOT NULL,          -- FILE|member|customer or API|member|customer
        lane_type     ENUM('FILE','API') NOT NULL,
        member        VARCHAR(100) NOT NULL,
        customer      VARCHAR(100) NOT NULL,
        is_open       TINYINT NOT NULL DEFAULT 0,     -- 1 = claimed by a task
        owner         VARCHAR(255) NULL,              -- ECS task ARN / worker id holding the lane
        heartbeat_at  DATETIME(3) NULL,
        attempts      INT NOT NULL DEFAULT 0,
        UNIQUE KEY uq_lane_key (lane_key),
        KEY ix_type_open (lane_type, is_open)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4""",
    """CREATE TABLE IF NOT EXISTS lc_lane_task (
        lane_task_id   BIGINT AUTO_INCREMENT PRIMARY KEY,
        lane_id        INT NOT NULL,
        run_id         INT NULL,
        runner_id      VARCHAR(255) NULL,
        dispatched_at  DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
        started_at     DATETIME(3) NULL,
        finished_at    DATETIME(3) NULL,
        files_done     INT NOT NULL DEFAULT 0,
        end_reason     VARCHAR(255) NULL,
        KEY ix_lane (lane_id), KEY ix_run (run_id)
    ) ENGINE=InnoDB""",
    """CREATE TABLE IF NOT EXISTS lc_job (
        job_id            BIGINT AUTO_INCREMENT PRIMARY KEY,
        run_id            INT NULL,
        lane_id           INT NOT NULL,
        file_key          VARCHAR(500) NOT NULL,
        file_name         VARCHAR(255) NOT NULL,
        status            ENUM('QUEUED','RUNNING','DONE','FAILED') NOT NULL DEFAULT 'QUEUED',
        attempts          INT NOT NULL DEFAULT 0,
        rows_total        INT NULL,
        rows_ok           INT NULL,
        rows_rejected     INT NULL,
        queued_at         DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
        started_at        DATETIME(3) NULL,
        finished_at       DATETIME(3) NULL,
        runner_id         VARCHAR(255) NULL,   -- task ARN that ran it (LiteKube leaves cContainerID empty)
        error             TEXT NULL,
        KEY ix_lane_status (lane_id, status, file_name),
        KEY ix_run (run_id), KEY ix_status (status)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4""",
    """CREATE TABLE IF NOT EXISTS lc_scale (
        id            BIGINT AUTO_INCREMENT PRIMARY KEY,
        run_id        INT NULL,
        at            DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
        file_lanes    INT NOT NULL,
        api_lanes     INT NOT NULL,
        desired       INT NOT NULL,
        running       INT NOT NULL,
        KEY ix_run (run_id)
    ) ENGINE=InnoDB""",
    """CREATE TABLE IF NOT EXISTS lc_rate_staging (
        id           BIGINT AUTO_INCREMENT PRIMARY KEY,
        job_id       BIGINT NOT NULL,
        customer     VARCHAR(100) NOT NULL,
        origin       VARCHAR(10) NOT NULL,
        destination  VARCHAR(10) NOT NULL,
        charge_code  VARCHAR(20) NOT NULL,
        rate_basis   VARCHAR(20) NOT NULL,
        currency     CHAR(3) NOT NULL,
        amount       DECIMAL(12,2) NOT NULL,
        valid_from   DATE NOT NULL,
        valid_to     DATE NOT NULL,
        KEY ix_job (job_id)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4""",
]


def connect(retries=30, autocommit=True):
    last = None
    for _ in range(retries):
        try:
            return pymysql.connect(
                host=config.DB_HOST, port=config.DB_PORT, user=config.DB_USER,
                password=config.DB_PASSWORD, database=config.DB_NAME,
                autocommit=autocommit, cursorclass=pymysql.cursors.DictCursor,
                connect_timeout=10,
            )
        except pymysql.err.OperationalError as e:  # DB still starting
            last = e
            time.sleep(2)
    raise last


def init_schema(conn):
    """Create tables. A POC database from the first version (no lc_meta) is dropped and rebuilt."""
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) n FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='lc_meta'")
        has_meta = cur.fetchone()["n"]
        version = None
        if has_meta:
            cur.execute("SELECT v FROM lc_meta WHERE k='schema_version'")
            r = cur.fetchone()
            version = int(r["v"]) if r else None
        if version != SCHEMA_VERSION:
            for t in ("lc_rate_staging", "lc_scale", "lc_job", "lc_lane_task", "lc_lane", "lc_run", "lc_meta"):
                cur.execute(f"DROP TABLE IF EXISTS {t}")
        for ddl in SCHEMA:
            cur.execute(ddl)
        cur.execute("REPLACE INTO lc_meta (k, v) VALUES ('schema_version', %s)", (str(SCHEMA_VERSION),))


def tables_ready(conn):
    with conn.cursor() as cur:
        try:
            cur.execute("SELECT v FROM lc_meta WHERE k='schema_version'")
            r = cur.fetchone()
            return bool(r) and int(r["v"]) == SCHEMA_VERSION
        except pymysql.err.ProgrammingError:
            return False


def get_or_create_lane(conn, lane_type, member, customer):
    key = f"{lane_type}|{member}|{customer}"
    with conn.cursor() as cur:
        cur.execute("SELECT lane_id FROM lc_lane WHERE lane_key=%s", (key,))
        row = cur.fetchone()
        if row:
            return row["lane_id"]
        cur.execute("INSERT IGNORE INTO lc_lane (lane_key, lane_type, member, customer) VALUES (%s,%s,%s,%s)",
                    (key, lane_type, member, customer))
        cur.execute("SELECT lane_id FROM lc_lane WHERE lane_key=%s", (key,))
        return cur.fetchone()["lane_id"]


def current_run(conn, create=False):
    """The open run, or a new one if create=True and none is open."""
    with conn.cursor() as cur:
        cur.execute("SELECT run_id FROM lc_run WHERE closed_at IS NULL ORDER BY run_id DESC LIMIT 1")
        r = cur.fetchone()
        if r:
            return r["run_id"]
        if not create:
            return None
        cur.execute("INSERT INTO lc_run () VALUES ()")
        return cur.lastrowid


def next_job_in_lane(cur, lane_id):
    """Same idea as LaneScheduleDAL.GetNextJobInLane. Order: file name, then arrival.
    (LiteKube orders by arrival only; name order makes the demo deterministic when
    a batch of files lands in S3 in random order.)"""
    cur.execute("SELECT job_id, file_name FROM lc_job WHERE lane_id=%s AND status='QUEUED' "
                "ORDER BY file_name, job_id LIMIT 1", (lane_id,))
    return cur.fetchone()


def heartbeat(conn, lane_id, owner):
    with conn.cursor() as cur:
        cur.execute("UPDATE lc_lane SET heartbeat_at=NOW(3) WHERE lane_id=%s AND owner=%s", (lane_id, owner))
        return cur.rowcount == 1


def close_lane(conn, lane_id, owner):
    """Give the lane back. If files arrived meanwhile the dispatcher simply reopens it
    on its next pass (LiteKube's iToDo rule, by construction)."""
    with conn.cursor() as cur:
        cur.execute("UPDATE lc_lane SET is_open=0, owner=NULL, heartbeat_at=NULL, attempts=0 "
                    "WHERE lane_id=%s AND owner=%s", (lane_id, owner))
