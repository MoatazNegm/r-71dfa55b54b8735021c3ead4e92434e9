"""STUB of the broker and of the node's service (see CONTRACT.md). The job rules are the real broker's.
Do not change."""
import asyncio, json, os, time, types
import master_jobs as J
from qnx_common import CODE_RE, Refused, seal, write_json

STAGES = ("slicing", "challenge", "slice-validation", "integration", "full-validation", "testing", "reporting")
NOTES = ("accepted", "started", "progress", "received", "cancel", "back")
JOB_KEEP = 7 * 86400


class Broker:
    def __init__(self, clock=time.time):
        self.jobs, self.nodes, self.messages, self.clock = {}, {}, [], clock
        self.down = False

    # ---- events: to every node that is up; a node that is away never gets them ----
    async def emit(self, typ, body):
        for n in list(self.nodes.values()):
            if not n.away:
                n.evt_broker = None
                await J.on_event(n, typ, json.loads(json.dumps(body)))

    def expire(self):
        t = self.clock()
        for k in [k for k, v in self.jobs.items() if t - v["at"] > JOB_KEEP]:
            self.jobs.pop(k)

    async def handle(self, seat, kind, data, env):
        if self.down:
            return {"ok": False, "code": "no_answer", "detail": "broker_down"}
        self.messages.append((seat, kind, dict(data)))
        self.expire()
        try:
            return await getattr(self, "h_" + kind)(seat, data, env)
        except Refused as r:
            return {"ok": False, "code": r.code}

    def check(self, data, keys):
        if set(data) - keys or "job_id" not in data:
            raise Refused("bad_job")

    def get(self, i):
        j = self.jobs.get(i)
        if not j:
            raise Refused("unknown_job")
        return j

    async def h_job(self, seat, data, env):
        self.check(data, {"job_id", "stage", "item", "link", "size", "need"})
        if data.get("stage") not in STAGES or not CODE_RE.match(str(data.get("item", ""))) or "link" not in data:
            raise Refused("bad_job")
        if data["job_id"] in self.jobs:
            return {"ok": True, "known": True}                 # accepted, but NO event
        self.jobs[data["job_id"]] = {"from": seat, "stage": data["stage"], "at": self.clock(), "winner": None}
        await self.emit("job.offer", {"from": seat, "env": env})
        return {"ok": True, "offered": True}

    async def h_job_bid(self, seat, data, env):
        self.check(data, {"job_id"})
        j = self.get(data["job_id"])
        if j.get("cancelled"):
            return {"ok": True, "won": False, "by": "cancelled"}
        if j["winner"]:
            return {"ok": True, "won": j["winner"] == seat, "by": j["winner"]}
        j["winner"] = seat
        await self.emit("job.granted", {"job_id": data["job_id"], "to": seat, "from": j["from"], "stage": j["stage"]})
        return {"ok": True, "won": True, "by": seat}

    async def h_job_note(self, seat, data, env):
        self.check(data, {"job_id", "type", "code"})
        if data.get("type") not in NOTES or ("code" in data and not CODE_RE.match(str(data["code"]))):
            raise Refused("bad_job")
        j, typ = self.get(data["job_id"]), data["type"]
        if typ == "cancel":
            if j["from"] != seat:
                raise Refused("not_owner")
            if j["winner"]:
                raise Refused("taken")
            j["cancelled"] = True
        elif typ == "back":
            if j["winner"] != seat:
                raise Refused("not_winner")
            j["winner"] = None
        elif typ == "received":
            if j["from"] != seat:
                raise Refused("not_owner")
        elif j["winner"] != seat:
            raise Refused("not_winner")
        await self.emit("job.note", {"from": seat, "env": env})
        if typ == "back":
            await self.emit("job.reopened", {"job_id": data["job_id"], "stage": j["stage"], "from": j["from"]})
        return {"ok": True}

    async def h_job_done(self, seat, data, env):
        self.check(data, {"job_id", "outcome", "link"})
        j = self.get(data["job_id"])
        if j["winner"] != seat:
            raise Refused("not_winner")
        await self.emit("job.done", {"from": seat, "env": env})
        return {"ok": True}


class Node:
    """What master_jobs sees of the service (`svc`). follower=False: this node keeps the records."""
    def __init__(self, broker, root, seat, follower=True):
        d = os.path.join(root, seat)
        os.makedirs(d, exist_ok=True)
        write_json(os.path.join(d, "seat.json"), {"seat": seat})
        self.away, self.logs = False, []
        keys = {s: "key-" + s for s in ("primary", "standby", "m3", "m4")}
        cid = "master" if seat == "primary" else seat

        async def send(nc, subject, kind, data, **kw):
            if self.away:
                return None, {"ok": False, "code": "no_answer", "detail": "broker_down"}
            return None, await broker.handle(seat, kind, data, seal(keys[seat], kind, data, cid))
        self.m = types.SimpleNamespace(dir=d, masters=lambda: keys, follower=lambda: follower, send=send,
                                       works=lambda: True, dr=lambda: {"seat": seat})
        self.nc = None
        broker.nodes[seat] = self

    def log(self, *a):
        self.logs.append(" ".join(str(x) for x in a))
