"""Report for one run (default: the latest): lanes, tasks, scaling, API latency, lane order."""
import statistics
from . import db


def _peak(intervals):
    ev = sorted([(a, 1) for a, b in intervals] + [(b, -1) for a, b in intervals], key=lambda e: (e[0], e[1]))
    n = peak = 0
    for _, d in ev:
        n += d
        peak = max(peak, n)
    return peak


def run(run_id=None, width=50):
    conn = db.connect()
    with conn.cursor() as cur:
        if run_id is None:
            cur.execute("SELECT MAX(run_id) r FROM lc_run")
            run_id = cur.fetchone()["r"]
        if run_id is None:
            print("No runs yet.")
            return
        run_id = int(run_id)
        cur.execute("""SELECT j.*, l.lane_key, l.lane_type FROM lc_job j JOIN lc_lane l USING (lane_id)
                       WHERE j.run_id=%s ORDER BY j.job_id""", (run_id,))
        jobs = cur.fetchall()
        cur.execute("SELECT * FROM lc_scale WHERE run_id=%s ORDER BY id", (run_id,))
        scale = cur.fetchall()
        cur.execute("SELECT lt.*, l.lane_key FROM lc_lane_task lt JOIN lc_lane l USING (lane_id) "
                    "WHERE lt.run_id=%s ORDER BY lt.lane_task_id", (run_id,))
        turns = cur.fetchall()
    if not jobs:
        print(f"Run {run_id}: no jobs.")
        return
    done = [j for j in jobs if j["started_at"] and j["finished_at"]]
    files = [j for j in done if j["lane_type"] == "FILE"]
    apis = [j for j in done if j["lane_type"] == "API"]
    status = {}
    for j in jobs:
        k = f"{j['lane_type']} {j['status']}"
        status[k] = status.get(k, 0) + 1
    t0 = min(j["queued_at"] for j in jobs)
    t1 = max(j["finished_at"] for j in done) if done else t0
    wall = max((t1 - t0).total_seconds(), 0.001)
    sec = lambda t: (t - t0).total_seconds()
    task_of = lambda j: (j["runner_id"] or "?").split("#")[0].rsplit("/", 1)[-1]

    print(f"\n=== Run {run_id} ===  " + ", ".join(f"{k}={v}" for k, v in sorted(status.items())))

    # ---- file lanes
    lanes = {}
    for j in files:
        lanes.setdefault(j["lane_key"], []).append(j)
    scale_x = width / wall
    print(f"\nFile lanes ({wall:.0f}s run; '.' waiting, '#' lane working)\n")
    print(f"{'lane':<30} {'files':>5} {'start s':>7} {'lane s':>7} {'tasks':>5} {'in order':>8}  timeline")
    all_ordered, longest = True, 0
    for key, js in sorted(lanes.items()):
        js.sort(key=lambda j: j["started_at"])
        first_q = min(j["queued_at"] for j in js)
        a, b = js[0]["started_at"], max(j["finished_at"] for j in js)
        ordered = ([j["file_name"] for j in js] == sorted(j["file_name"] for j in js)
                   and all(x["finished_at"] <= y["started_at"] for x, y in zip(js, js[1:])))
        all_ordered &= ordered
        longest = max(longest, (b - a).total_seconds())
        q, s, e = int(sec(first_q) * scale_x), int(sec(a) * scale_x), max(int(sec(a) * scale_x) + 1, int(sec(b) * scale_x))
        bar = " " * q + "." * (s - q) + "#" * (e - s)
        print(f"{key.split('|', 1)[1][:30]:<30} {len(js):>5} {sec(a):>7.0f} {(b - a).total_seconds():>7.0f}"
              f" {len({task_of(j) for j in js}):>5} {'yes' if ordered else 'NO':>8}  |{bar:<{width}}|")

    # ---- API jobs
    if apis:
        lat = sorted((j["finished_at"] - j["queued_at"]).total_seconds() for j in apis)
        p95 = lat[min(len(lat) - 1, int(len(lat) * 0.95))]
        api_lanes = len({j["lane_key"] for j in apis})
        print(f"\nAPI pushes: {len(apis)} jobs in {api_lanes} lanes, queued->done median {statistics.median(lat):.1f}s,"
              f" p95 {p95:.1f}s, max {lat[-1]:.1f}s (no task start per job)")

    # ---- tasks and scaling
    tasks = {task_of(j) for j in done}
    print(f"\nWorker tasks used: {len(tasks)}")
    if scale:
        print("Scaling decisions (s from start: active file lanes + API lanes -> desired / running tasks):")
        for r in scale:
            print(f"  {max(0, sec(r['at'])):>6.0f}s  {r['file_lanes']:>3} file + {r['api_lanes']:>3} API"
                  f"  -> desired {r['desired']}, running {r['running']}")
    peak_tasks = max((r["running"] for r in scale), default=0)

    lane_sum = sum((max(x["finished_at"] for x in js) - js[0]["started_at"]).total_seconds() for js in lanes.values())
    print(f"\nPeak worker tasks running          : {peak_tasks}")
    print(f"Peak file lanes worked at once      : {_peak([(js[0]['started_at'], max(x['finished_at'] for x in js)) for js in lanes.values()]) if lanes else 0}")
    print(f"Peak jobs running at once           : {_peak([(j['started_at'], j['finished_at']) for j in done])}")
    print(f"File lanes one after another        : {lane_sum:.0f}s  (one slot, like LiteKube with POD = 1)")
    print(f"Actual wall-clock time              : {wall:.0f}s  ({lane_sum / wall:.1f}x faster)")
    print(f"Longest single lane                 : {longest:.0f}s  (with strict lane order this sets the total)")
    print(f"Files in every lane ran in order    : {'yes' if all_ordered else 'NO - check lane logic'}")

    # ---- double claim: no lane held by two slots at the same time
    by_lane, overlaps = {}, 0
    for t in turns:
        if t["started_at"]:
            by_lane.setdefault(t["lane_id"], []).append((t["started_at"], t["finished_at"] or t1))
    for iv in by_lane.values():
        iv.sort()
        overlaps += sum(1 for (a1, b1), (a2, b2) in zip(iv, iv[1:]) if a2 < b1)
    print(f"Lane held by two tasks at once      : {'never' if not overlaps else f'{overlaps} times - DOUBLE CLAIM'}")
    taken = [t for t in turns if (t["end_reason"] or "").startswith("task lost")]
    failed = [j for j in jobs if j["status"] == "FAILED"]
    retried = [j for j in jobs if j["attempts"] > 1]
    print(f"Lanes taken over after a task died  : {len(taken)}")
    print(f"Jobs retried / failed               : {len(retried)} / {len(failed)}"
          + "".join(f"\n    failed: {j['lane_key'].split('|', 1)[1]} {j['file_name']}: {(j['error'] or '')[:80]}" for j in failed))
