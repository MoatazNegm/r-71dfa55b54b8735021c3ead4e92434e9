#!/usr/bin/env python3
"""Check of the repeated announcement of an unwon offer. Stubs of this tree only."""
import argparse, asyncio, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import master_jobs as J
import master_records as R
from broker_stub import Broker, Node
from qnx_common import CODE_RE, seal, write_json

RES = []
BUSY = set()                                       # seats whose stages are busy
R.stage_busy = lambda hdir, h: False
_busy = J.busy
J.busy = lambda d, stage: os.path.basename(d) in BUSY


class Clock:
    t = 1000000.0

    def time(self):
        return self.t

    def now(self):
        return int(self.t)


C = Clock()
J.now, J.time = C.now, C


def step(ok, what):
    RES.append(bool(ok))
    print(("PASS " if ok else "FAIL ") + what)


def run(x):
    return asyncio.run(x)


class Net:
    def __init__(self, root, name, seats=("primary", "standby", "m3")):
        self.root = os.path.join(root, name)
        os.makedirs(os.path.join(self.root, "in"))
        open(os.path.join(self.root, "in", "task.md"), "w").write("the task\n")
        BUSY.clear()
        self.b = Broker(clock=C.time)
        self.n = {s: Node(self.b, self.root, s, follower=(s != "standby")) for s in seats}
        for n in self.n.values():                  # "standby" keeps the records
            write_json(os.path.join(n.m.dir, "seat.json"), {"seat": os.path.basename(n.m.dir)})
        self.a = self.n["primary"]

    def state(self, seat):
        return J.load(self.n[seat].m.dir)

    def put(self, stage="slicing", item="T1"):
        i = J.put(self.a.m.dir, stage, item, os.path.join(self.root, "in"))["id"]
        run(J.send_out(self.a))
        return i

    def later(self, sec, who=("primary",)):
        C.t += sec
        for s in who:
            run(J.tick(self.n[s]))

    def sent(self, i, seat="primary"):
        return [(k, d) for s, k, d in self.b.messages if s == seat and d["job_id"] == i and k in ("job", "job_note")]

    def rows(self, seat, kind, i):
        return len([e for e in R.events(self.n[seat].m.dir) if e["kind"] == kind and e["code"] == i])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True)
    root = os.path.abspath(ap.parse_args().dir)
    os.makedirs(os.path.join(root, "shared"), exist_ok=True)
    os.environ["QNX_DBSYNC_REPO"] = os.path.join(root, "shared")
    step(J.ANNOUNCE_EVERY == 600, "the interval is 600 s")

    # 1: the same job, learnt by a node that was away
    w = Net(root, "away")
    BUSY.update(["primary", "standby"])
    w.n["m3"].away = True
    i = w.put()
    before = dict(w.state("standby")["seen"][i])
    w.later(599)
    step(len(w.sent(i)) == 1, "nothing in the first interval")
    w.n["m3"].away = False
    w.later(2)
    st = w.state("standby")
    step(len(w.sent(i)) == 2 and w.sent(i)[1][1].get("code") == "re:slicing:T1", "announced again with a code")
    step(w.b.jobs[i]["winner"] == "m3" and w.state("m3")["won"][i]["item"] == "T1",
         "the node that was away learns it, bids at once and wins")
    step(len(st["seen"]) == 1 and st["seen"][i].get("bid_at") == before.get("bid_at") and
         st["seen"][i]["at"] == before["at"] and w.rows("standby", "job_offered", i) == 1 and
         w.rows("standby", "job_note", i) == 1,
         "a node that knows it: same entry, one record, bid_at kept")
    C.t += 1
    for x in ("m3",):
        run(J.tick(w.n[x]))
    step(w.state("m3")["won"][i]["item"] == "T1", "the winner keeps its job")
    n = len(w.sent(i))
    w.later(1300)
    step(len(w.sent(i)) == n, "a won offer is not announced again")

    # 1: busy when it first hears the repeat, bids later by tick
    w = Net(root, "busy")
    BUSY.update(["primary", "standby", "m3"])
    w.n["m3"].away = True
    i = w.put()
    w.n["m3"].away = False
    w.later(601)
    step(i in w.state("m3")["seen"] and not w.b.jobs[i]["winner"], "learnt while busy, not bid")
    BUSY.discard("m3")
    w.later(61, ("m3",))
    step(w.b.jobs[i]["winner"] == "m3", "bids by tick when free")

    # 1: closed by unknown_job is lifted; closed by cancel stays
    for name, gap in (("forgot7", 7 * 86400 + 10), ("lost", 601)):
        w = Net(root, name)
        BUSY.update(["primary", "standby", "m3"])
        i = w.put()
        if name == "lost":
            w.b.jobs.clear()
        else:
            C.t += gap
        BUSY.discard("m3")
        w.b.expire()
        run(J.bid(w.n["m3"], i))
        step(w.state("m3")["seen"][i].get("closed"), name + ": a bid answered unknown_job closes it")
        w.later(601)
        step(w.state("primary")["mine"][i].get("forgot") and not w.b.jobs, name + ": the repeat finds it forgotten")
        w.later(601)
        step(w.b.jobs.get(i, {}).get("winner") == "m3" and w.rows("standby", "job_offered", i) == 1 and
             len(w.state("m3")["seen"]) == 1, name + ": put again with the same id, lifted, bid for, one record")
        step([k for k, _ in w.sent(i)] == ["job", "job_note", "job"], name + ": one message per interval")

    # 1: given back; a node that saw the grant and missed the reopening
    w = Net(root, "back")
    BUSY.update(["primary", "standby"])
    i = w.put()
    step(w.b.jobs[i]["winner"] == "m3", "won by m3")
    BUSY.discard("standby")
    w.n["standby"].away = True
    J.note(w.n["m3"].m.dir, i, "back")
    BUSY.add("standby")
    run(J.send_out(w.n["m3"]))
    w.n["standby"].away = False
    BUSY.discard("standby")
    step(w.state("standby")["seen"][i].get("taken") == "m3" and not w.b.jobs[i]["winner"], "reopened, one node missed it")
    w.later(601)
    step(w.b.jobs[i]["winner"] == "standby", "the repeat lifts its taken mark and it bids")

    # 2: queued repeats, cancel, done, closed
    w = Net(root, "cancel")
    BUSY.update(["primary", "standby", "m3"])
    i = w.put()
    w.a.away = True
    w.later(601)                                   # the repeat waits for the broker
    J.note(w.a.m.dir, i, "cancel")
    w.a.away = False
    w.later(601)
    step([d.get("type") for _, d in w.sent(i)] == [None, "cancel"], "a queued repeat is dropped after cancel")
    old = {"job_id": i, "type": "received", "code": "re:slicing:T1"}
    BUSY.clear()
    run(J.on_event(w.n["m3"], "job.note", {"from": "primary", "env": seal("key-primary", "job_note", old, "master")}))
    step(not w.b.jobs[i]["winner"] and w.state("m3")["seen"][i]["closed"], "a late repeat after cancel: no bid")

    w = Net(root, "cancel-unseen")
    BUSY.update(["primary", "standby"])
    w.n["m3"].away = True
    i = w.put()
    w.n["m3"].away = False
    J.note(w.a.m.dir, i, "cancel")
    run(J.send_out(w.a))
    run(J.on_event(w.n["m3"], "job.note", {"from": "primary", "env": seal(
        "key-primary", "job_note", {"job_id": i, "type": "received", "code": "re:slicing:T1"}, "master")}))
    step(not [m for m in w.b.messages if m[0] == "m3"], "cancel seen but not the offer: a repeat makes no bid")

    w = Net(root, "missed-grant")
    BUSY.update(["primary", "standby"])
    w.a.away = False
    real = J.on_event

    async def deaf(svc, typ, body):
        if svc is w.a and typ in ("job.granted", "job.note") and not w.hear:
            return
        await real(svc, typ, body)
    J.on_event, w.hear = deaf, False
    i = w.put()
    w.later(1, ("m3",))
    step(J.unwon(w.state("primary")["mine"][i]) and w.b.jobs[i]["winner"] == "m3", "the asker missed the grant")
    w.hear = True
    w.later(601)
    run(J.send_out(w.n["m3"]))
    step(w.state("primary")["mine"][i]["winner"] == "m3", "the winner answers the repeat, the asker learns it")
    n = len(w.sent(i))
    w.later(1300)
    step(len(w.sent(i)) == n, "no more repeats")
    J.on_event = real

    w = Net(root, "cancel-taken")                  # grant missed, cancel refused by the broker as taken
    BUSY.update(["primary", "standby"])
    J.on_event, w.hear = deaf, False
    i = w.put()
    w.later(1, ("m3",))
    J.note(w.a.m.dir, i, "cancel")
    run(J.send_out(w.a))
    was = w.state("primary")["mine"][i]["state"]
    w.hear = True
    J.note(w.n["m3"].m.dir, i, "progress")
    run(J.send_out(w.n["m3"]))
    J.on_event = real
    m = w.state("primary")["mine"][i]
    step(was == "cancelled" and w.b.jobs[i]["winner"] == "m3" and m["state"] == "working" and m.get("winner") == "m3" and
         "T1" in J.items_out(w.a.m.dir), "a refused cancel: a note of the winner brings the job back")

    w = Net(root, "done")
    BUSY.update(["primary", "standby"])
    i = w.put()
    run(J.send_out(w.n["m3"]))
    J.done(w.n["m3"].m.dir, i, None)
    run(J.send_out(w.n["m3"]))
    J.close(w.a.m.dir, i)
    run(J.send_out(w.a))
    n = len(w.sent(i))
    w.later(1300)
    step(len(w.sent(i)) == n, "done and closed: not announced")
    norm = [d for _, d in w.sent(i) if d.get("type") == "received"]
    step(norm and all("code" not in d for d in norm), "the normal confirmation has no code and still works")

    # 3: restart, flood, broker down
    w = Net(root, "flood")
    BUSY.update(["primary", "standby", "m3"])
    i = w.put()
    for _ in range(60):
        w.later(60)
    step(len(w.sent(i)) == 1 + 5 or len(w.sent(i)) == 1 + 6, "about one message per interval (%d in 3600 s)" % len(w.sent(i)))
    w.b.down = True
    n = len(w.b.messages)
    tries = []
    send = w.a.m.send

    async def counting(*a, **kw):
        tries.append(C.t)
        return await send(*a, **kw)
    w.a.m.send = counting
    for _ in range(60):
        w.later(60)
    out = [x for x in w.state("primary")["out"] if x["data"]["job_id"] == i]
    step(len(out) == 1 and len(tries) <= 7 and len(w.b.messages) == n,
         "broker down: one repeat waits, tried once per interval (%d)" % len(tries))
    fresh = Node(w.b, w.root, "primary")           # a restarted service: only jobs.json counts
    w.n["primary"] = w.a = fresh
    write_json(os.path.join(fresh.m.dir, "seat.json"), {"seat": "primary"})
    w.b.down = False
    n = len(w.sent(i))
    w.later(601)
    step(len(w.sent(i)) == n + 1, "after a restart the repeat goes on")

    # 3: put waiting for the broker queues no repeat
    w = Net(root, "slow-put")
    BUSY.update(["primary", "standby", "m3"])
    w.b.down = True
    i = w.put()
    for _ in range(30):
        w.later(60)
    step(len(w.state("primary")["out"]) == 1, "no repeat while the put still waits")

    # 4: every stage and 40 characters; a longer item does no harm
    w = Net(root, "codes")
    BUSY.update(["primary", "standby", "m3"])
    ids = {s: w.put(s, "a:" + "x" * 38) for s in J.STAGES}
    long_ = w.put("full-validation", "y" * 64)
    w.later(601)
    w.later(1)
    ok = all(CODE_RE.match(w.sent(i)[-1][1].get("code", "")) for i in ids.values())
    step(ok and len(w.sent(long_)) == 1 and not w.state("primary")["out"], "codes fit for all stages; long item: none")

    # 1: KEEP counts from the last repeat
    w = Net(root, "keep")
    BUSY.update(["primary", "standby", "m3"])
    i = w.put()
    for _ in range(16):
        w.later(86400)
    w.later(601)                                   # past the broker's 7 days a repeat may first find it forgotten
    w.later(601)
    step(w.state("m3")["seen"][i]["at"] < C.now() - J.KEEP and w.rows("standby", "job_offered", i) == 1,
         "older than KEEP by its first hearing, still one record")
    BUSY.discard("m3")
    J.clean(w.n["m3"].m.dir)
    w.later(61, ("m3",))
    step(w.b.jobs.get(i, {}).get("winner") == "m3", "an offer still repeated is not older than KEEP")
    sys.exit(0 if all(RES) else 1)


if __name__ == "__main__":
    main()
