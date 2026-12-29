"""Process ONE job (one file or one API push). Stands in for today's worker_pod.py and,
like it, runs as a child process started by the lane engine, which checks its exit code.

Reads the CSV, validates each row, bulk-inserts good rows into lc_rate_staging in
batches (one commit per batch, not per row), then records counts and timings.
"""
import csv
import datetime as dt
import logging
import time
from decimal import Decimal, InvalidOperation
from . import config
from .storage import get_storage

log = logging.getLogger("worker")

COLUMNS = ["origin", "destination", "charge_code", "rate_basis", "currency", "amount", "valid_from", "valid_to"]
INSERT_SQL = ("INSERT INTO lc_rate_staging (job_id, customer, origin, destination, charge_code, rate_basis,"
              " currency, amount, valid_from, valid_to) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)")

_storage = None


def storage():
    global _storage
    if _storage is None:
        _storage = get_storage()
    return _storage


def validate(row):
    try:
        if any(not (row.get(c) or "").strip() for c in COLUMNS):
            return None
        amount = Decimal(row["amount"])
        vf = dt.date.fromisoformat(row["valid_from"])
        vt = dt.date.fromisoformat(row["valid_to"])
        if amount < 0 or vt < vf or len(row["currency"]) != 3:
            return None
        return (row["origin"].strip(), row["destination"].strip(), row["charge_code"].strip(),
                row["rate_basis"].strip(), row["currency"].strip().upper(), amount, vf, vt)
    except (InvalidOperation, ValueError, KeyError):
        return None


def _sleep_rows(n):
    if config.SIMULATE_MS_PER_ROW:
        time.sleep(config.SIMULATE_MS_PER_ROW * n / 1000)


def run_job(job_id, runner_id, ctrl, data):
    """Run one job. ctrl = autocommit connection, data = transactional connection.
    Returns True on success. On failure the job goes back to QUEUED (first failure)
    or FAILED (second); unlike LiteKube, a failed job is never treated as done."""
    with ctrl.cursor() as cur:
        cur.execute("UPDATE lc_job SET status='RUNNING', attempts=attempts+1, started_at=NOW(3), runner_id=%s "
                    "WHERE job_id=%s", (runner_id, job_id))
        cur.execute("SELECT j.file_key, j.attempts, l.customer FROM lc_job j JOIN lc_lane l USING (lane_id) "
                    "WHERE job_id=%s", (job_id,))
        job = cur.fetchone()
    total = ok = bad = 0
    t0 = time.time()
    try:
        with storage().open_text(job["file_key"]) as fh, data.cursor() as cur:
            if job["attempts"] > 1:
                # Retry: clear rows from the earlier attempt, in its own short transaction.
                # (Only on retry: a DELETE that matches nothing still takes gap locks and
                # deadlocks with other workers' inserts. Found in the first POC run.)
                cur.execute("DELETE FROM lc_rate_staging WHERE job_id=%s", (job_id,))
                data.commit()
            batch = []
            reader = csv.DictReader(fh)
            missing = [c for c in COLUMNS if c not in (reader.fieldnames or [])]
            if missing:
                raise ValueError(f"file rejected: missing columns {missing}")
            for row in reader:
                total += 1
                v = validate(row)
                if v is None:
                    bad += 1
                    continue
                batch.append((job_id, job["customer"], *v))
                if len(batch) >= config.BATCH_SIZE:
                    cur.executemany(INSERT_SQL, batch)
                    data.commit()
                    ok += len(batch)
                    _sleep_rows(len(batch))
                    batch.clear()
            if batch:
                cur.executemany(INSERT_SQL, batch)
                ok += len(batch)
                _sleep_rows(len(batch))
            data.commit()
        with ctrl.cursor() as cur:
            cur.execute("UPDATE lc_job SET status='DONE', finished_at=NOW(3), rows_total=%s, rows_ok=%s,"
                        " rows_rejected=%s, error=NULL WHERE job_id=%s", (total, ok, bad, job_id))
        log.info("job %s done: %s rows (%s ok, %s rejected) in %.1fs", job_id, total, ok, bad, time.time() - t0)
        return True
    except Exception as e:
        data.rollback()
        final = job["attempts"] >= config.MAX_ATTEMPTS
        with ctrl.cursor() as cur:
            if final:
                cur.execute("UPDATE lc_job SET status='FAILED', finished_at=NOW(3), error=%s WHERE job_id=%s",
                            (str(e)[:2000], job_id))
            else:
                cur.execute("UPDATE lc_job SET status='QUEUED', started_at=NULL, error=%s WHERE job_id=%s",
                            (f"retrying after: {str(e)[:1900]}", job_id))
        log.exception("job %s %s", job_id, "FAILED" if final else "failed, will retry")
        return False


def main(job_id, runner_id):
    """Entry for the child process: python -m app.main job <job_id> <runner_id>. Exit 0 = done."""
    from . import db
    ok = run_job(int(job_id), runner_id, db.connect(), db.connect(autocommit=False))
    raise SystemExit(0 if ok else 1)
