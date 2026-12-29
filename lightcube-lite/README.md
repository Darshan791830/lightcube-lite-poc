# LightCube-lite v2: lane engine on ECS Fargate (POC)

A small, self-contained sample of the target design for moving LiteKube from one EC2 server to ECS.
It uses made-up rate files only and does not connect to any existing system.

**One ECS service. Each task is a lane engine that owns up to N lanes (default 4 in the demo, 10 in production)
and runs each lane's files one at a time, in order. The service runs ceil(active lanes / N) tasks, at least 1,
so small API pushes start at once. A task never stops while it still owns lanes.**

```
Customer 1 drops 100 files -> lane 1 -> files run one by one, in order  \
Customer 2 drops  50 files -> lane 2 -> files run one by one, in order   >  lanes spread over tasks,
Customer 3 drops 150 files -> lane 3 -> files run one by one, in order   >  N lanes per task
API pushes, 6 customers    -> 6 lanes -> reserved slots, start at once  /
```

## How it maps to LiteKube

| LiteKube on one EC2 today | This POC |
|---|---|
| RTOS manager on one server, lanes kept in memory | Every task is a lane engine; lane state lives in MariaDB |
| `MarkLaneOpenAndNotTodo` | Atomic claim: `UPDATE lc_lane SET is_open=1, owner=? WHERE lane_id=? AND is_open=0` (one row changed = yours) |
| Restart resumes every open lane | A task owns nothing at start; lanes with no heartbeat for the timeout are taken over (conditional update on the old heartbeat) |
| `maxPods` on one box | `LANES_PER_TASK` (N) per task x `MAX_TASKS` (M) tasks |
| Next lane = lowest `iLaneID` | Next lane = oldest waiting job |
| Worker exit code ignored, failed job treated as done | Exit code checked; retried once, then FAILED; the lane carries on |
| `cContainerID` / `cPodName` empty | Job row records the task and slot that ran it |
| No HA, deploy must drain the box | Scale-in protection ON while a task owns lanes; deploys start new tasks while old ones finish |
| Python `worker_pod.py` as child process | `python -m app.main job <id>` as child process (stand-in for `worker_pod.py`) |

There is no separate manager service. The one task that holds the MariaDB lock `GET_LOCK('lightcube_leader')` also does
intake (S3 files -> job rows) and scaling (sets the service's desired count). If that task dies the lock is freed and
another task takes over within seconds.

```mermaid
flowchart LR
  F[Files + API pushes] -->|S3 inbox/ and api/| S3[(S3)]
  subgraph ECS service "workers" (1..M tasks)
    T1[Task 1<br/>N lane slots<br/>+ leader: intake, scaling]
    T2[Task 2<br/>N lane slots]
    T3[Task ...]
  end
  T1 -->|move to work/, insert jobs| DB[(RDS MariaDB<br/>lc_lane: claim, owner, heartbeat<br/>lc_job, lc_lane_task, lc_scale)]
  T1 -->|UpdateService desiredCount| ECS[ECS]
  T1 & T2 & T3 -->|claim lane, heartbeat 30 s, run files in order| DB
  T1 & T2 & T3 -->|read file| S3
```

## Run it from GitHub Actions (OIDC, no access keys)

One-time setup is unchanged from v1 (bootstrap role in CloudShell, `AWS_ACCOUNT_ID` variable). If v1 is already set up,
just replace the repo contents with this version and run **deploy**: the stack updates itself and the POC tables are rebuilt.

Actions tab > *LightCube POC on ECS Fargate* > Run workflow:

| Action | What it shows | Time |
|---|---|---|
| `deploy` | Builds the image, deploys one `workers` service (starts with 1 task) | ~3 min on update, ~15 min first time |
| `run-demo` | Drops 100 / 50 / 150 files for 3 customers, 60 API pushes and 1 bad file; follows the leader log; report on the run summary page | ~10 min |
| `kill-task` | Crashes one task mid-file. Another task takes its lanes after the heartbeat timeout (120 s in the demo) and re-runs the interrupted file | run during `run-demo` |
| `stop-task` | Stops one task gracefully: it finishes its current files and releases its lanes | run during `run-demo` |
| `report` | Prints the latest run's report again | ~1-2 min |
| `teardown` | Deletes everything | ~10 min |

While `run-demo` runs, open the ECS console link (`ClusterConsoleUrl`) and show the `workers` service going from 1 task to 3, then back to 1.

## What the report shows

Each run gets its own report (a second run no longer mixes in the first). Example from a local run (kill -9 test included):

```
File lanes (152s run; '.' waiting, '#' lane working)
lane                           files start s  lane s tasks in order  timeline
MEMBER_AE|CUSTOMER_3             150       6     146     2      yes  | ####################...|
MEMBER_IN|CUSTOMER_1             100       1      59     1      yes  |###########             |
MEMBER_SG|CUSTOMER_2              50       1      30     1      yes  |######                  |
MEMBER_XX|CUSTOMER_BAD             2       6       1     1      yes  | .#                     |

API pushes: 60 jobs in 6 lanes, queued->done median 2.6s, p95 4.5s (no task start per job)
Scaling decisions: 4 file + 6 API lanes -> desired 3 ... 1 file lane -> desired 1
Files in every lane ran in order    : yes
Lane held by two tasks at once      : never
Lanes taken over after a task died  : 1
Jobs retried / failed               : 1 / 1   (the bad file: retried once, then FAILED; lane continued)
```

Files in a lane run in **file-name order** (`file_0001`, `file_0002`, ...). LiteKube uses arrival order (`iScheduleID`);
the POC uses names so the result does not depend on the order S3 happens to receive a batch upload.

## The 11 POC tests (section 4 of the design doc)

| # | Test | This POC |
|---|---|---|
| 1 | Lane order kept | Yes: "in order" column, every lane |
| 2 | Lanes spread across tasks | Yes: scaling log and "tasks" column. For the 25-lane version use `lanes` input with 25 customers and `lanes_per_task=10` |
| 3 | Scale out and in | Yes: 1 -> 3 -> 1 tasks in the scaling log and ECS console |
| 4 | Crash recovery | Yes: `kill-task`; report shows lanes taken over and the file re-run. Duplicate-row check needs the real worker (here a re-run deletes its own earlier rows) |
| 5 | Failed jobs handled | Yes: bad file retried once, FAILED, lane continues |
| 6 | No double claim | Yes: "Lane held by two tasks at once: never". Start with 3 tasks at once by deploying with `MinTasks=3` |
| 7 | API jobs not blocked | Yes: reserved slot per task; API median/p95 in the report |
| 8 | RDS holds up | **No**: needs the real worker and a restored prod DB copy |
| 9 | Task size | **No**: needs the largest real files |
| 10 | Protection and deploys | Partly: run `deploy` (or `stop-task`) during `run-demo`; tasks holding lanes keep running until their lanes are done. Confirm in the ECS console that Fargate honours protection |
| 11 | Cost | From task hours in the scaling log; not computed |

Next step for tests 8 and 9: replace `app/worker.py` with a call to the real `worker_pod.py` and point the stack at a restored DB copy.

## Settings

| Setting | Demo default | Production guess | Where |
|---|---|---|---|
| Lane slots per task (N) | 4 | 10 | `lanes_per_task` input / `LanesPerTask` |
| Reserved API slots per task | 1 | 2 | `ApiReservedSlots` |
| Tasks min..max (M) | 1..5 | 1..M, M x N set from RDS limits | `MinTasks`, `max_tasks` |
| Heartbeat / takeover | 30 s / 120 s | 30 s / 300 s | `HeartbeatTimeout` |
| Task size | 1 vCPU / 2 GB | from test 9 (guess 4 vCPU / 16 GB for 10 lanes) | `WorkerCpu`, `WorkerMemory` |
| Simulated delay | 5 ms/row (each 400-row file ~2 s) | 0 | `simulate_ms_per_row` |
| Yield a lane after N files | off | maybe 20 (fairness) | `MAX_FILES_PER_LANE_TURN` env |

Scaling in the POC is done by the leader calling `UpdateService`, so the effect is visible within seconds. In production the
same number can be published as a CloudWatch metric and handed to ECS Service Auto Scaling (target tracking).

## Run it on a laptop (no AWS)

```bash
docker compose up -d --build
python3 -m app.main samples --out ./data --rows 100 --bad-file
docker compose logs -f worker           # report prints when the queue drains
docker compose down -v && rm -rf data   # clean up
```
Locally, extra "tasks" are processes inside one container, so `kill-task` is not meaningful there.

## Files

```
app/worker_service.py  the lane engine (one per task): slots, protection, SIGTERM drain, crash marker
app/lanes.py           lane claim, takeover, heartbeat, run files in order as child processes
app/leader.py          leader lock, intake, scaling, end-of-run report
app/worker.py          one job (stand-in for worker_pod.py)
app/scaler.py          ECS UpdateService, or local processes
app/report.py          per-run report and checks
app/make_samples.py    scenario generator
infra/lightcube-poc.yaml   S3, RDS MariaDB, ECS cluster + "workers" service, roles
infra/bootstrap-oidc.yaml  one-time GitHub OIDC deploy role
.github/workflows/lightcube-poc.yml  deploy / run-demo / kill-task / stop-task / report / teardown
```

## Approximate cost while deployed (ap-south-1 list prices; check current pricing)

RDS db.t4g.micro ~$0.02/h, one 1 vCPU / 2 GB Fargate task ~$0.05/h (more only while lanes need them). A demo session is well under $1; run `teardown` afterwards.
