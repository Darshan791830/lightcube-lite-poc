"""Lane claim, takeover and lane draining, used by every lane slot of the worker service.

Claim (atomic, in the DB; LiteKube keeps lanes in memory):
    UPDATE lc_lane SET is_open=1, owner=? ... WHERE lane_id=? AND is_open=0
Takeover of a lane whose task died (no heartbeat for HEARTBEAT_TIMEOUT), keyed on the old heartbeat:
    UPDATE lc_lane SET owner=? ... WHERE lane_id=? AND is_open=1 AND heartbeat_at=<old value>
Only one of several tasks racing for the same lane can change the row.
"""
import logging
import subprocess
import sys
import threading
from . import config, db

log = logging.getLogger("lane")


def claim_lane(conn, lane):
    """lane = row with lane_id, is_open, heartbeat_at, owner. Returns (lane_task_id, owner) or None."""
    run_id = db.current_run(conn)
    with conn.cursor() as cur:
        cur.execute("INSERT INTO lc_lane_task (lane_id, run_id) VALUES (%s,%s)", (lane["lane_id"], run_id))
        lt = cur.lastrowid
        owner = f"lt:{lt}"
        if not lane["is_open"]:
            cur.execute("UPDATE lc_lane SET is_open=1, owner=%s, heartbeat_at=NOW(3), attempts=0 "
                        "WHERE lane_id=%s AND is_open=0", (owner, lane["lane_id"]))
        else:
            cur.execute("UPDATE lc_lane SET owner=%s, heartbeat_at=NOW(3), attempts=attempts+1 "
                        "WHERE lane_id=%s AND is_open=1 AND heartbeat_at=%s", (owner, lane["lane_id"], lane["heartbeat_at"]))
        if cur.rowcount != 1:
            cur.execute("DELETE FROM lc_lane_task WHERE lane_task_id=%s", (lt,))
            return None
        if lane["is_open"]:  # takeover: close the dead task's turn, re-queue the file it was on
            old = lane["owner"]
            if old and old.startswith("lt:"):
                cur.execute("UPDATE lc_lane_task SET finished_at=NOW(3), end_reason='task lost; lane taken over' "
                            "WHERE lane_task_id=%s AND finished_at IS NULL", (int(old[3:]),))
            cur.execute("UPDATE lc_job SET status=IF(attempts >= %s,'FAILED','QUEUED'), "
                        "finished_at=IF(attempts >= %s, NOW(3), NULL), error='task stopped mid-file' "
                        "WHERE lane_id=%s AND status='RUNNING'",
                        (config.MAX_ATTEMPTS, config.MAX_ATTEMPTS, lane["lane_id"]))
            log.warning("took over lane %s from %s (no heartbeat)", lane["lane_id"], old)
    return lt, owner


class Heartbeat(threading.Thread):
    """Beats every HEARTBEAT_SECONDS while the lane is held. Sets .lost if another task took it."""

    def __init__(self, lane_id, owner):
        super().__init__(daemon=True)
        self.lane_id, self.owner = lane_id, owner
        self.stop_evt, self.lost = threading.Event(), False

    def run(self):
        conn = db.connect()
        while not self.stop_evt.wait(config.HEARTBEAT_SECONDS):
            try:
                conn.ping(reconnect=True)
                if not db.heartbeat(conn, self.lane_id, self.owner):
                    self.lost = True
                    return
            except Exception:
                log.exception("heartbeat error")
        conn.close()

    def stop(self):
        self.stop_evt.set()


def run_child(job_id, runner_id):
    """Run the worker as a child process, as LiteKube runs worker_pod.py. Returns the exit code."""
    return subprocess.run([sys.executable, "-m", "app.main", "job", str(job_id), runner_id]).returncode


def drain_lane(lane_id, lane_task_id, owner, runner_id, ctrl, max_files=0, should_stop=lambda: False):
    """Run the lane's files one at a time, in order, until the lane is empty."""
    with ctrl.cursor() as cur:
        cur.execute("UPDATE lc_lane_task SET started_at=NOW(3), runner_id=%s WHERE lane_task_id=%s",
                    (runner_id, lane_task_id))
    hb = Heartbeat(lane_id, owner)
    hb.start()
    done, reason = 0, "lane empty"
    try:
        while True:
            if hb.lost:
                reason = "lane taken over by another task"
                break
            if should_stop():
                db.close_lane(ctrl, lane_id, owner)
                reason = "task draining (stop/deploy)"
                break
            with ctrl.cursor() as cur:
                job = db.next_job_in_lane(cur, lane_id)
            if job is None:
                db.close_lane(ctrl, lane_id, owner)
                break
            code = run_child(job["job_id"], runner_id)
            if code != 0:
                # Exit code checked (LiteKube ignores it). If the child died without recording
                # anything, the job is still RUNNING: re-queue it once, then fail it.
                with ctrl.cursor() as cur:
                    cur.execute("UPDATE lc_job SET status=IF(attempts >= %s,'FAILED','QUEUED'), "
                                "finished_at=IF(attempts >= %s, NOW(3), NULL), "
                                "error=COALESCE(error, %s) WHERE job_id=%s AND status='RUNNING'",
                                (config.MAX_ATTEMPTS, config.MAX_ATTEMPTS, f"worker exit code {code}", job["job_id"]))
                log.warning("lane %s job %s exit code %s", lane_id, job["job_id"], code)
            done += 1
            if max_files and done >= max_files:
                db.close_lane(ctrl, lane_id, owner)
                reason = f"yielded after {done} files"
                break
    finally:
        hb.stop()
        with ctrl.cursor() as cur:
            cur.execute("UPDATE lc_lane_task SET finished_at=COALESCE(finished_at, NOW(3)), files_done=%s, "
                        "end_reason=COALESCE(end_reason, %s) WHERE lane_task_id=%s", (done, reason, lane_task_id))
    return done, reason
