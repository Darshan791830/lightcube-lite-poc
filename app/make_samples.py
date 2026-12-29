"""Generate made-up rate CSVs in the drop layout.

Default scenario = the lane example from the 28 Dec call: three customers drop 100, 50 and
150 files, plus small API pushes from other customers arriving during the drop.

    inbox/<member>/<customer>/file_0001.csv   big-file lanes
    api/<member>/<customer>/push_0001.csv     API lanes (<=50 rows)
"""
import argparse
import datetime as dt
import os
import random

PORTS = ["INNSA", "INMUN", "CNSHA", "SGSIN", "AEJEA", "NLRTM", "DEHAM", "USLAX", "USNYC", "AUSYD", "AUMEL", "GBFXT"]
CHARGES = ["OFR", "BAF", "THC", "DOC", "CFS", "ISPS"]
BASIS = ["PER_CBM", "PER_TON", "PER_SHIPMENT", "PER_20FT", "PER_40FT"]
HEADER = "origin,destination,charge_code,rate_basis,currency,amount,valid_from,valid_to\n"
DEFAULT_LANES = "MEMBER_IN/CUSTOMER_1:100,MEMBER_SG/CUSTOMER_2:50,MEMBER_AE/CUSTOMER_3:150"


def write_file(path, rows, bad_pct, header=HEADER):
    today = dt.date.today()
    with open(path, "w", newline="") as fh:
        fh.write(header)
        for _ in range(rows):
            o, d = random.sample(PORTS, 2)
            vf = today + dt.timedelta(days=random.randint(0, 30))
            vt = vf + dt.timedelta(days=random.randint(7, 120))
            amt = f"{random.uniform(5, 3000):.2f}"
            if random.random() < bad_pct:  # deliberately broken row (rejected, not a failure)
                amt = random.choice(["", "abc", "-10"])
            fh.write(f"{o},{d},{random.choice(CHARGES)},{random.choice(BASIS)},USD,{amt},{vf},{vt}\n")


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="./samples")
    ap.add_argument("--lanes", default=DEFAULT_LANES, help="member/customer:files,... (big-file lanes)")
    ap.add_argument("--rows", type=int, default=400, help="rows per big file")
    ap.add_argument("--api-lanes", type=int, default=6, help="customers sending API pushes")
    ap.add_argument("--api-pushes", type=int, default=60, help="total API pushes")
    ap.add_argument("--api-rows", type=int, default=50)
    ap.add_argument("--bad-file", action="store_true", help="add one file the worker rejects (tests retry + FAILED)")
    ap.add_argument("--bad-pct", type=float, default=0.01)
    a = ap.parse_args(argv)
    n = 0
    for spec in a.lanes.split(","):
        lane, count = spec.rsplit(":", 1)
        member, customer = lane.split("/")
        d = os.path.join(a.out, "inbox", member, customer)
        os.makedirs(d, exist_ok=True)
        for k in range(1, int(count) + 1):
            write_file(os.path.join(d, f"file_{k:04d}.csv"), a.rows, a.bad_pct)
            n += 1
    if a.bad_file:
        d = os.path.join(a.out, "inbox", "MEMBER_XX", "CUSTOMER_BAD")
        os.makedirs(d, exist_ok=True)
        write_file(os.path.join(d, "file_0001.csv"), 10, 0, header="wrong,header\n")
        write_file(os.path.join(d, "file_0002.csv"), a.rows, a.bad_pct)  # lane must continue after the failure
        n += 2
    for i in range(1, a.api_pushes + 1):
        c = (i - 1) % max(1, a.api_lanes) + 1
        d = os.path.join(a.out, "api", f"MEMBER_API{c}", f"API_CUSTOMER_{c}")
        os.makedirs(d, exist_ok=True)
        write_file(os.path.join(d, f"push_{i:04d}.csv"), a.api_rows, 0)
    print(f"Wrote {n} big files and {a.api_pushes} API pushes under {a.out}")


if __name__ == "__main__":
    main()
