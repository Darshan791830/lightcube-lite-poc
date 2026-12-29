"""Leader duties. There is no separate manager service: whichever worker task holds the
MariaDB lock GET_LOCK('lightcube_leader') does these, and if that task dies the lock is
released and another task takes over within seconds.

1. INTAKE - each file in inbox/<member>/<customer>/ becomes a QUEUED job in a FILE lane;
            each push in api/<member>/<customer>/ a QUEUED job in an API lane.
            (Production: S3 event -> SQS -> this insert; the job table stays the master record.)
2. SCALE  - desired tasks = ceil(active lanes / LANES_PER_TASK), between MIN_TASKS and MAX_TASKS.
            Tasks pick lanes themselves; the leader never assigns them.
3. REPORT - when everything is drained, close the run and print its report.
"""
import logging
import math
import time
from . import config, db
from .scaler import get_scaler
from .storage import get_storage

log = logging.getLogger("leader")
LOCK = "lightcube_leader"


def intake(conn, storage):
    for key, lane_type, member, customer, name in storage.list_inbox():
        run_id = db.current_run(conn, create=True)
        lane_id = db.get_or_create_lane(conn, lane_type, member, customer)
        work_key = storage.claim(key, member, customer, name)
        with conn.cursor() as cur:
            cur.execute("INSERT INTO lc_job (run_id, lane_id, file_key, file_name) VALUES (%s,%s,%s,%s)",
                        (run_id, lane_id, work_key, name))
            if lane_type == "FILE":
                log.info("job %s queued  %s lane %s|%s file=%s", cur.lastrowid, lane_type, member, customer, name)


def active_lanes(conn):
    with conn.cursor() as cur:
        cur.execute("""SELECT l.lane_type, COUNT(DISTINCT l.lane_id) n FROM lc_lane l
                       WHERE l.is_open = 1 OR EXISTS (SELECT 1 FROM lc_job j WHERE j.lane_id = l.lane_id
                                                      AND j.status IN ('QUEUED','RUNNING'))
                       GROUP BY l.lane_type""")
        got = {r["lane_type"]: r["n"] for r in cur.fetchall()}
    return got.get("FILE", 0), got.get("API", 0)


def scale(conn, scaler, state):
    file_lanes, api_lanes = active_lanes(conn)
    desired = min(config.MAX_TASKS, max(config.MIN_TASKS, math.ceil((file_lanes + api_lanes) / config.LANES_PER_TASK)))
    cur_desired, running = scaler.current()
    if desired != cur_desired:
        scaler.set(desired, conn)
        log.info("active lanes: %s file + %s API -> worker tasks %s -> %s (running now %s)",
                 file_lanes, api_lanes, cur_desired, desired, running)
    elif hasattr(scaler, "tick"):
        scaler.tick(conn)
    key = (file_lanes, api_lanes, desired, running)
    if key != state.get("last_scale"):
        state["last_scale"] = key
        with conn.cursor() as c:
            c.execute("INSERT INTO lc_scale (run_id, file_lanes, api_lanes, desired, running) VALUES (%s,%s,%s,%s,%s)",
                      (db.current_run(conn), file_lanes, api_lanes, desired, running))


def maybe_report(conn):
    run_id = db.current_run(conn)
    if run_id is None:
        return
    with conn.cursor() as cur:
        cur.execute("SELECT SUM(status IN ('QUEUED','RUNNING')) active, COUNT(*) total FROM lc_job WHERE run_id=%s",
                    (run_id,))
        r = cur.fetchone()
        cur.execute("SELECT COUNT(*) n FROM lc_lane WHERE is_open=1")
        open_lanes = cur.fetchone()["n"]
    if r["total"] and not int(r["active"] or 0) and not open_lanes:
        with conn.cursor() as cur:
            cur.execute("UPDATE lc_run SET closed_at=NOW(3) WHERE run_id=%s", (run_id,))
        from . import report
        log.info("queue drained, report for run %s follows", run_id)
        report.run(run_id)


def lead(stop):
    """Try to become leader; while leader, run the duties. Returns when leadership is lost."""
    conn = db.connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT GET_LOCK(%s, 0) got", (LOCK,))
            if cur.fetchone()["got"] != 1:
                return False
        log.info("this task is now the leader (intake + scaling)")
        db.init_schema(conn)
        storage, scaler, state = get_storage(), get_scaler(), {}
        while not stop():
            with conn.cursor() as cur:  # no auto-reconnect here: a new connection would not hold the lock
                cur.execute("SELECT IS_USED_LOCK(%s) = CONNECTION_ID() mine", (LOCK,))
                if cur.fetchone()["mine"] != 1:
                    log.warning("leader lock lost")
                    return True
            intake(conn, storage)
            scale(conn, scaler, state)
            maybe_report(conn)
            time.sleep(config.POLL_SECONDS)
        return True
    finally:
        try:
            conn.close()
        except Exception:
            pass
