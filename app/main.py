"""Entry point:  python -m app.main <worker-service|job JOB_ID RUNNER|report [run_id]|init-db|samples ...>"""
import logging
import sys

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)-10s %(message)s", stream=sys.stdout)


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "worker-service"
    if cmd == "job":
        from .worker import main as job_main
        job_main(sys.argv[2], sys.argv[3])
    elif cmd == "worker-service":
        from .worker_service import run
        run()
    elif cmd == "report":
        from .report import run
        run(sys.argv[2] if len(sys.argv) > 2 else None)
    elif cmd == "init-db":
        from . import db
        db.init_schema(db.connect())
        print("schema ready")
    elif cmd == "samples":
        from .make_samples import main as m
        m(sys.argv[2:])
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main()
