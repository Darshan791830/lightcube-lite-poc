"""The worker service: the only service. Every ECS task is a lane engine with LANES_PER_TASK
lane slots. A slot claims one lane in the DB, runs that lane's files one at a time in order
(each as a child process, exit code checked), gives the lane back when it is empty, and
picks the next lane (oldest waiting job first).

* API_RESERVED_SLOTS slots per task only take API lanes, so pushes never wait behind files.
* Lanes whose task died (no heartbeat for HEARTBEAT_TIMEOUT) are taken over by any free slot.
* While any slot holds a lane the task turns ECS scale-in protection ON, so scale-in and
  deploys only stop tasks that have finished their lanes.
* SIGTERM: stop claiming, finish the current files, release lanes, exit.
* One task at a time also acts as leader (intake + scaling), see leader.py.
"""
import json
import logging
import os
import signal
import socket
import threading
import time
import urllib.request
from . import config, db
from .lanes import claim_lane, drain_lane

log = logging.getLogger("worker-svc")

CANDIDATES_SQL = """
SELECT l.lane_id, l.is_open, l.owner, l.heartbeat_at FROM lc_lane l
WHERE ((l.is_open = 0 AND EXISTS (SELECT 1 FROM lc_job j WHERE j.lane_id = l.lane_id AND j.status = 'QUEUED'))
       OR (l.is_open = 1 AND l.heartbeat_at < NOW(3) - INTERVAL %s SECOND))
  {type_filter}
ORDER BY (SELECT MIN(j.queued_at) FROM lc_job j WHERE j.lane_id = l.lane_id AND j.status IN ('QUEUED','RUNNING')), l.lane_id
LIMIT 20
"""

STOP = threading.Event()


def task_identity():
    """(runner_id, task_arn or None). On ECS the task ARN, locally host:pid."""
    uri = os.environ.get("ECS_CONTAINER_METADATA_URI_V4")
    if uri:
        try:
            with urllib.request.urlopen(uri + "/task", timeout=2) as r:
                arn = json.load(r)["TaskARN"]
                return arn, arn
        except Exception:
            log.exception("could not read task metadata")
    return f"local:{socket.gethostname()}:{os.getpid()}", None


class Protection:
    """ECS task scale-in protection, ON while at least one slot holds a lane."""

    def __init__(self, task_arn):
        self.task_arn, self.busy, self.lock, self.on = task_arn, 0, threading.Lock(), None
        self.ecs = None
        if task_arn and config.ECS_CLUSTER:
            import boto3
            self.ecs = boto3.client("ecs")

    def _set(self, enabled):
        if self.ecs is None or self.on == enabled:
            return
        try:
            kw = {"expiresInMinutes": 240} if enabled else {}
            self.ecs.update_task_protection(cluster=config.ECS_CLUSTER, tasks=[self.task_arn],
                                            protectionEnabled=enabled, **kw)
            self.on = enabled
            log.info("scale-in protection %s", "ON (holding lanes)" if enabled else "OFF (idle)")
        except Exception:
            log.exception("update_task_protection failed")

    def enter(self):
        with self.lock:
            self.busy += 1
            self._set(True)

    def leave(self):
        with self.lock:
            self.busy -= 1
            if self.busy == 0:
                self._set(False)

    def renew(self):
        with self.lock:
            if self.busy and self.ecs:
                self.on = None
                self._set(True)


def slot(n, runner, prot, api_only):
    ctrl = db.connect()
    sql = CANDIDATES_SQL.format(type_filter="AND l.lane_type = 'API'" if api_only else "")
    slot_id = f"{runner}#slot{n}"
    while not STOP.is_set():
        try:
            ctrl.ping(reconnect=True)
            if not db.tables_ready(ctrl):
                time.sleep(5)
                continue
            with ctrl.cursor() as cur:
                cur.execute(sql, (config.HEARTBEAT_TIMEOUT,))
                lanes = cur.fetchall()
            claimed = None
            for lane in lanes:
                claimed = claim_lane(ctrl, lane)
                if claimed:
                    break
            if not claimed:
                STOP.wait(1)
                continue
            lt, owner = claimed
            prot.enter()
            try:
                done, reason = drain_lane(lane["lane_id"], lt, owner, slot_id, ctrl,
                                          config.MAX_FILES_PER_TASK, STOP.is_set)
            finally:
                prot.leave()
            log.info("slot %s: lane %s released after %s jobs (%s)", n, lane["lane_id"], done, reason)
        except Exception:
            log.exception("slot %s error", n)
            STOP.wait(5)


def leader_loop():
    from .leader import lead
    while not STOP.is_set():
        try:
            lead(STOP.is_set)
        except Exception:
            log.exception("leader error")
        STOP.wait(5)


def run():
    runner, task_arn = task_identity()
    prot = Protection(task_arn)
    n_api = min(config.API_RESERVED_SLOTS, config.LANES_PER_TASK - 1)
    signal.signal(signal.SIGTERM, lambda *_: (log.info("SIGTERM: draining, no new lanes"), STOP.set()))
    log.info("worker task up: %s, %s lane slots (%s reserved for API lanes)",
             runner.rsplit("/", 1)[-1], config.LANES_PER_TASK, n_api)
    threads = [threading.Thread(target=slot, args=(i, runner, prot, i < n_api), daemon=True)
               for i in range(config.LANES_PER_TASK)]
    threads.append(threading.Thread(target=leader_loop, daemon=True))
    for t in threads:
        t.start()
    from .storage import get_storage
    crash_key = f"control/crash/{runner.rsplit('/', 1)[-1].split(':')[-1]}"
    store = get_storage()
    last_renew = time.time()
    while not STOP.wait(5):
        if time.time() - last_renew > 1800:
            prot.renew()
            last_renew = time.time()
        try:
            if store.exists(crash_key):  # POC crash test: die hard, mid-file, no cleanup
                log.warning("crash marker %s found: exiting hard (simulated task crash)", crash_key)
                os._exit(137)
        except Exception:
            pass
    for t in threads:
        t.join(timeout=3600)
    log.info("drained, exiting")
