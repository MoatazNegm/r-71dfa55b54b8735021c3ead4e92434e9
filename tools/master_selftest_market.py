#!/usr/bin/env python3
"""Check of the market as it is today (passes before the change and must pass after it)."""
import argparse, asyncio, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import master_jobs as J
import master_records as R
from broker_stub import Broker, Node
from qnx_common import write_json

RES = []


def step(ok, what):
    RES.append(bool(ok))
    print(("PASS " if ok else "FAIL ") + what)


def busy(node, yes):
    write_json(os.path.join(node.m.dir, "seat.json"), {"seat": os.path.basename(node.m.dir), "busy": yes})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True)
    root = os.path.abspath(ap.parse_args().dir)
    os.makedirs(os.path.join(root, "shared"), exist_ok=True)
    os.makedirs(os.path.join(root, "in"), exist_ok=True)
    open(os.path.join(root, "in", "task.md"), "w").write("the task\n")
    os.environ["QNX_DBSYNC_REPO"] = os.path.join(root, "shared")
    b = Broker()
    a, s = Node(b, root, "primary", follower=False), Node(b, root, "standby")
    busy(a, True)                                 # the asker's own stage is busy: it does not bid
    i = J.put(a.m.dir, "slicing", "T1", os.path.join(root, "in"))["id"]
    asyncio.run(J.send_out(a))
    step(b.jobs[i]["winner"] == "standby" and J.load(s.m.dir)["won"][i]["item"] == "T1", "offered, bid for, won")
    step([e["kind"] for e in R.events(a.m.dir)].count("job_offered") == 1, "the offer is recorded once")
    sys.exit(0 if all(RES) else 1)


if __name__ == "__main__":
    main()
