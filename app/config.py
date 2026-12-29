"""All settings come from environment variables so the same image runs locally and on ECS."""
import os


def env(name, default=None, cast=str):
    v = os.environ.get(name, default)
    return cast(v) if v is not None else None


DB_HOST = env("DB_HOST", "localhost")
DB_PORT = env("DB_PORT", "3306", int)
DB_USER = env("DB_USER", "lightcube")
DB_PASSWORD = env("DB_PASSWORD", "lightcube")
DB_NAME = env("DB_NAME", "lightcube")

# Where files are dropped: "local" (a folder) or "s3" (a bucket prefix)
STORAGE = env("STORAGE", "local")
LOCAL_ROOT = env("LOCAL_ROOT", "./data")
S3_BUCKET = env("S3_BUCKET", "")

# How the worker service is scaled: "local" (subprocesses) or "ecs" (UpdateService desiredCount)
LAUNCHER = env("LAUNCHER", "local")
POLL_SECONDS = env("POLL_SECONDS", "5", float)
MAX_ATTEMPTS = env("MAX_ATTEMPTS", "2", int)

# ECS settings (only used when LAUNCHER=ecs)
ECS_CLUSTER = env("ECS_CLUSTER", "")

# Worker tuning
BATCH_SIZE = env("BATCH_SIZE", "1000", int)
# Optional artificial delay per row, so a small demo file runs long enough to
# see jobs overlapping. 0 = real speed. Always say it is simulated when demoing.
SIMULATE_MS_PER_ROW = env("SIMULATE_MS_PER_ROW", "0", float)

# Lane design (v2): one worker service, each task owns up to LANES_PER_TASK lanes
LANES_PER_TASK = env("LANES_PER_TASK", "10", int)        # lane slots per ECS task
API_RESERVED_SLOTS = env("API_RESERVED_SLOTS", "2", int)  # slots per task kept for API lanes, so tiny pushes never wait behind big files
MIN_TASKS = env("MIN_TASKS", "1", int)                    # always on: API pushes start at once
MAX_TASKS = env("MAX_TASKS", "5", int)
MAX_FILES_PER_TASK = env("MAX_FILES_PER_LANE_TURN", "0", int)  # 0 = drain the lane; N = yield the slot after N files
HEARTBEAT_SECONDS = env("HEARTBEAT_SECONDS", "30", float)
HEARTBEAT_TIMEOUT = env("HEARTBEAT_TIMEOUT", "300", float)      # another task takes the lane over after this
ECS_WORKER_SERVICE = env("ECS_WORKER_SERVICE", "")
