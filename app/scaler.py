"""Sets how many worker tasks run. ECS: the worker service's desiredCount. Local: subprocesses.

Scale-out is immediate. Scale-in only lowers desiredCount; ECS then stops only tasks
whose scale-in protection is off, i.e. tasks that have finished all their lanes.
(Production alternative: publish ActiveLanes as a CloudWatch metric and let ECS Service
Auto Scaling do this with target tracking.)"""
import os
import subprocess
import sys
from . import config


class EcsScaler:
    def __init__(self):
        import boto3
        self.ecs = boto3.client("ecs")

    def current(self):
        s = self.ecs.describe_services(cluster=config.ECS_CLUSTER, services=[config.ECS_WORKER_SERVICE])["services"][0]
        return s["desiredCount"], s["runningCount"]

    def set(self, n, conn=None):
        self.ecs.update_service(cluster=config.ECS_CLUSTER, service=config.ECS_WORKER_SERVICE, desiredCount=n)


class LocalScaler:
    """Laptop stand-in: each 'task' is a worker-service subprocess. Scale-in stops only
    processes that hold no lane, which is what ECS scale-in protection gives you."""

    def __init__(self):
        self.procs = []
        self.desired = 0

    def _alive(self):
        self.procs = [p for p in self.procs if p.poll() is None]
        return self.procs

    # this (leader) process counts as the first task; it never stops itself
    def current(self):
        return self.desired, 1 + len(self._alive())

    def set(self, n, conn=None):
        self.desired = n
        alive = self._alive()
        n -= 1
        while len(alive) < n:
            alive.append(subprocess.Popen([sys.executable, "-m", "app.main", "worker-service"], env=os.environ.copy()))
        extra = len(alive) - n
        if extra > 0 and conn is not None:
            with conn.cursor() as cur:
                cur.execute("SELECT lt.runner_id FROM lc_lane l JOIN lc_lane_task lt "
                            "ON l.owner = CONCAT('lt:', lt.lane_task_id) WHERE l.is_open = 1")
                busy = {r["runner_id"].split("#")[0] for r in cur.fetchall() if r["runner_id"]}
            for p in list(alive):
                if extra == 0:
                    break
                if not any(b.endswith(f":{p.pid}") for b in busy):
                    p.terminate()
                    extra -= 1

    def tick(self, conn):  # keep trying to scale in idle processes
        self.set(self.desired, conn)


def get_scaler():
    return EcsScaler() if config.LAUNCHER == "ecs" else LocalScaler()
