#!/usr/bin/env python3
"""master_jobs: (coder master 1.8.0, broker 1.6.0) the masters' market: a stage's work offered on the network.

Every master of the network does the same work. A slicing (any task, on any master) and, when a stage is busy here, an
item of another stage, is OFFERED to every master through the broker; the masters compete for it like clients for a
coding task: the first bid wins (the broker decides). The winner runs that stage's flow (for slicing: the slicer, then
the challenger) and hands the result back to the master that asked, which owns the task and carries on with its clients.
Every step (offer, granted, accepted, started, progress, done, received) is an event of the broker that every master
sees; the master that keeps the records (the active one) records each of them.

The messages go through the broker; the DATA goes through the network's private sync repo (the same repo for every
master): jobs/<job id>/in (the asking master's files) and jobs/<job id>/out (the winner's), named in the message by the
repo's NAME and the path, never a URL or a token.

  put --stage slicing --item TASK --files DIR    offer a job (its input files: the task description, the repo link ...)
  list                                           this master's jobs (asked here; won here) with their state and age
  note --id J --type started|progress [--code STAGE]   the winner tells every master where the job is
  done --id J --files DIR [--outcome done|failed]       the winner hands the result back
  back --id J                                    the winner gives the job back (it is offered again)
  cancel --id J                                  the asking master takes it back, only while nobody won it
  result --id J                                  the result's folder here (the asking master carries on from it)
  close --id J                                   the asking master took the result over: the job leaves the list
  clean                                          this master's finished jobs leave the sync repo (daily)
The service bids by itself for a job whose stage is free here, fetches the files and wakes the supervisor
(job:N for a job won here, job_done:N for a result of a job asked here). Every command prints ONE line of JSON.
An offer asked here that nobody won is announced again every ANNOUNCE_EVERY seconds: as a job_note of type "received"
WITH a code "re:<stage>:<item>" (without a code "received" still only confirms a result), because the broker relays it
for an unwon offer and emits nothing for a second put of a known job."""
import argparse, json, os, re, secrets, shutil, sys, threading, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import master_records as R
from qnx_common import CODE_RE, Locked, Refused, now, read_json, write_json

PUT, BID, NOTE, DONE = "qnx.m.job.put", "qnx.m.job.bid", "qnx.m.job.note", "qnx.m.job.done"
STAGES = {"slicing": ("slicer", "challenger"), "challenge": ("challenger",), "slice-validation": ("slice-validator",),
          "integration": ("integrator",), "full-validation": ("full-validator",), "testing": ("tester",),
          "reporting": ("reporter",)}
ID_RE = re.compile(r"^j-[0-9a-f]{12}$")
ITEM_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$")
STATE = "jobs.json"
RETRY = 120
BID_AGAIN = 60                                     # (1.10.0) an open offer is bid for again at most this often
KEEP = 14 * 86400
ANNOUNCE_EVERY = 600                               # seconds between two announcements of an offer nobody won
AGAIN = "re"                                       # first part of the code of a repeated announcement


def P(d, *n):
    return os.path.join(os.path.abspath(d), *n)

def load(d):
    s = read_json(P(d, STATE)) or {}
    s.setdefault("mine", {})
    s.setdefault("won", {})
    s.setdefault("out", [])                          # messages for the broker, sent by the service until it takes them
    s.setdefault("seen", {})                         # offers of the network (to bid again when one is reopened)
    return s

def save(d, s):
    write_json(P(d, STATE), s)

def locked(d):
    return Locked(P(d, STATE))

def D():
    import master_dbsync
    return master_dbsync

def repo_name(d):
    """The sync repo's NAME (what a job's link names): the same repo for every master of the network."""
    url = os.environ.get("QNX_DBSYNC_REPO") or ""
    name = os.path.basename(url.rstrip("/")) if url else D().pair_name(d)
    name = name[:-4] if name.endswith(".git") else name
    if not name or not re.match(r"^[A-Za-z0-9_.-]{1,100}$", name) or name.startswith((".", "-")):
        raise Refused("no_sync_repo", "the network's private sync repo is not set up")
    return name

def seat(d):
    return R.seat_of(d) or "primary"

def queue(d, kind, data):
    s = load(d)
    s["out"].append({"kind": kind, "data": data, "at": time.time(), "sent": 0})
    return s

def unwon(m):
    """Is this entry of `mine` an offer that may be announced?"""
    return bool(m) and m.get("state") == "offered" and not m.get("winner")

def job_link(d, i):
    return {"repo": repo_name(d), "path": "jobs/%s/in" % i}

def announce(d):
    """Queue the repeats that are due (all it needs is in jobs.json, so it goes on after a restart): none while an
    earlier announcement of the offer still waits for the broker; none for an item too long for the code."""
    with locked(d):
        s = load(d)
        t, added = now(), False
        waiting = {x["data"].get("job_id") for x in s["out"] if x["kind"] == "job" or x.get("again")}
        for i, m in sorted(s["mine"].items()):
            if not unwon(m) or i in waiting or m.get("stage") not in STAGES or \
                    t - int(m.get("announce_at") or m.get("at") or t) < ANNOUNCE_EVERY:
                continue
            code = "%s:%s:%s" % (AGAIN, m["stage"], m.get("item"))
            if not CODE_RE.match(code):
                continue
            if m.get("forgot"):                      # the broker knows the job no more: only a put announces it
                try:
                    link = job_link(d, i)
                except Refused:
                    continue
                kind, data = "job", {"job_id": i, "stage": m["stage"], "item": m["item"], "link": link,
                                     "size": int(m.get("size") or 0)}
            else:
                kind, data = "job_note", {"job_id": i, "type": "received", "code": code}
            s["out"].append({"kind": kind, "data": data, "at": time.time(), "sent": 0, "again": True})
            m["announce_at"] = t
            added = True
        if added:
            save(d, s)

def seen_at(v):
    """When an offer of the network was last heard of (KEEP counts from here)."""
    return int(v.get("again_at") or v.get("at") or 0)


# ---------- the CLI (the supervisor) ----------
def put(d, stage, item, src):
    if stage not in STAGES:
        raise Refused("bad_stage", "one of " + ", ".join(STAGES))
    if not ITEM_RE.match(item or ""):
        raise Refused("bad_item", "the task or slice ID the job is for")
    dbs = D()
    if not dbs.configured(d):
        raise Refused("no_network", "no other master: do the stage here")
    i = "j-" + secrets.token_hex(6)
    rd = dbs.need_repo(d)
    with Locked(P(d, "dbsync-git")):
        dbs.fetch_rebase(rd)
        n = dbs.copy_tree(src, os.path.join(rd, "jobs", i, "in"))
        dbs.git_commit_push(rd, ["jobs/" + i], "job %s %s" % (stage, i))
    size = sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(os.path.join(rd, "jobs", i, "in")) for f in fs)
    link = job_link(d, i)
    with locked(d):
        s = queue(d, "job", {"job_id": i, "stage": stage, "item": item, "link": link, "size": size})
        s["mine"][i] = {"stage": stage, "item": item, "at": now(), "state": "offered", "winner": None, "notes": [],
                        "size": size}
        save(d, s)
    R.add_event(R.connect(d), "job_put", agent=stage, cd=i, note=item)
    return {"ok": True, "id": i, "stage": stage, "item": item, "files": n}

def note(d, i, typ, code=None):
    with locked(d):
        s = load(d)
        j = s["won"].get(i)
        if typ in ("started", "progress", "back"):
            if not j or j["state"] in ("done", "given_back"):
                raise Refused("not_yours", "a job won here and not done")
        elif typ == "cancel":
            m = s["mine"].get(i)
            if not m or m["state"] != "offered" or m.get("winner"):
                raise Refused("taken", "only a job asked here that nobody won")
        data = {"job_id": i, "type": typ}
        if code:
            data["code"] = str(code)[:64]
        s = queue(d, "job_note", data)
        if typ == "back":
            s["won"][i].update(state="given_back", back_at=now(), backs=int(s["won"][i].get("backs") or 0) + 1)
        elif typ == "cancel":
            s["mine"][i]["state"] = "cancelled"
        elif j:
            j["state"] = typ if typ == "started" else j["state"]
            j["last_note"] = now()
        save(d, s)
    return {"ok": True, "id": i, "type": typ}

def done(d, i, src, outcome="done"):
    if outcome not in ("done", "failed"):
        raise Refused("bad_outcome", "done or failed")
    s = load(d)
    if i not in s["won"] or s["won"][i]["state"] in ("done", "given_back"):
        raise Refused("not_yours", "a job won here and not done")
    dbs = D()
    data = {"job_id": i, "outcome": outcome}
    n = 0
    if src:
        rd = dbs.need_repo(d)
        with Locked(P(d, "dbsync-git")):
            dbs.fetch_rebase(rd)
            n = dbs.copy_tree(src, os.path.join(rd, "jobs", i, "out"))
            dbs.git_commit_push(rd, ["jobs/%s/out" % i], "job %s out" % i)
        data["link"] = {"repo": repo_name(d), "path": "jobs/%s/out" % i}
    with locked(d):
        s = queue(d, "job_done", data)
        s["won"][i]["state"] = "done"
        s["won"][i]["done_at"] = now()
        save(d, s)
    R.add_event(R.connect(d), "job_finished", agent=s["won"][i]["stage"], cd=i, note=outcome)
    return {"ok": True, "id": i, "outcome": outcome, "files": n}

def result(d, i):
    s = load(d)
    m = s["mine"].get(i)
    if not m or m["state"] not in ("done", "received"):
        raise Refused("not_ready", "no result here yet")
    return {"ok": True, "id": i, "item": m["item"], "outcome": m.get("outcome"), "files": P(d, "jobs-out", i, "out"),
            "by": m.get("winner")}

def close(d, i):
    with locked(d):
        s = load(d)
        m = s["mine"].get(i)
        if not m:
            raise Refused("unknown_job")
        m["state"] = "closed"
        m["closed_at"] = now()
        save(d, s)
    return {"ok": True, "id": i}

def listing(d, t=None):
    t = t or now()
    s = load(d)
    def row(i, j):
        return dict({k: v for k, v in j.items() if k != "notes"}, id=i, age_s=t - int(j.get("at") or t),
                    last_note=(j.get("notes") or [None])[-1])
    return {"ok": True,
            "asked_here": [row(i, j) for i, j in sorted(s["mine"].items()) if j["state"] not in ("closed", "cancelled")],
            "won_here": [row(i, j) for i, j in sorted(s["won"].items()) if j["state"] not in ("done", "given_back")],
            "waiting_for_the_broker": len(s["out"])}

def clean(d):
    """Finished jobs leave the sync repo (each master removes only the folders it wrote) and the list."""
    dbs = D()
    s = load(d)
    t = now()
    gone = [("jobs/%s/in" % i) for i, j in s["mine"].items() if j["state"] in ("closed", "cancelled", "received")]
    gone += [("jobs/%s/out" % i) for i, j in s["won"].items() if j["state"] == "done" and t - int(j.get("done_at") or t) > 86400]
    n = 0
    if gone:
        rd = dbs.need_repo(d)
        with Locked(P(d, "dbsync-git")):
            dbs.fetch_rebase(rd)
            real = [g for g in gone if os.path.isdir(os.path.join(rd, g))]
            for g in real:
                shutil.rmtree(os.path.join(rd, g))
            if real:
                dbs.git(rd, "add", "-A", "jobs")
                dbs.git(rd, "commit", "-q", "-m", "jobs cleaned")
                dbs.push_git(rd)
            n = len(real)
    with locked(d):
        s = load(d)
        for k in ("mine", "won"):
            for i in [i for i, j in s[k].items() if j["state"] in ("closed", "cancelled", "done", "given_back") and
                      t - int(j.get("closed_at") or j.get("done_at") or j.get("at") or t) > KEEP]:
                s[k].pop(i)
                shutil.rmtree(P(d, "jobs-in", i), ignore_errors=True)
                shutil.rmtree(P(d, "jobs-out", i), ignore_errors=True)
        for i in [i for i, v in s["seen"].items() if t - (seen_at(v) or t) > KEEP]:
            s["seen"].pop(i)
        save(d, s)
    return {"ok": True, "removed_from_repo": n}


# ---------- what wakes the supervisor ----------
def wake_marks(d):
    """(job:N) jobs won here, files here, not done; (job_done:N) results of jobs asked here, fetched, not closed."""
    s = load(d)
    engine = os.environ.get("QNX_FLOW", "1") != "0"     # (1.9.0) the stage engine runs slicings won here and takes
    won = sorted(i for i, j in s["won"].items() if j["state"] in ("ready", "started") and   # their results itself
                 not (engine and j.get("stage") == "slicing"))
    res = sorted(i for i, j in s["mine"].items() if j["state"] == "done" and not (engine and j.get("stage") == "slicing"))
    return won, res

def items_out(d):
    """The items this master offered (not cancelled): never sliced here again (slicer queue, stall check); the result
    comes back as the job's."""
    try:
        s = load(d)
    except Exception:
        return set()
    return {j["item"] for j in s["mine"].values() if j["state"] != "cancelled"}

def busy(d, stage):
    """The stage's helpers are busy here, or a job of that stage won here is not done."""
    c = R.connect(d)
    hdir = R.meta_get(c, "helpers_dir", "") or None
    if stage == "testing":                           # testers run side by side: busy only when no tester has room
        try:
            import master_tests
            return master_tests.capacity(d, hdir)["free"] < 1
        except Exception:
            return True
    if any(R.stage_busy(hdir, h) for h in STAGES[stage]):
        return True
    s = load(d)
    if any(j["stage"] == stage and j["state"] in ("granted", "ready", "started") for j in s["won"].values()):
        return True
    if stage == "slicing":
        q, sb = R.slicer_queue(c, hdir, d)
        return bool(q) or sb                         # this master's own tasks come first
    return False


# ---------- the service's part ----------
_LOCK = threading.Lock()

def _check(svc, b, kind):
    """The envelope of another master, checked against its key; returns (seat, data)."""
    from master_lib import MASTER_IDS
    from qnx_common import open_env
    if not isinstance(b, dict) or b.get("from") not in MASTER_IDS:
        raise Refused("bad_from")
    pub = svc.m.masters().get(b["from"])
    if not pub:
        raise Refused("unknown_master")
    return b["from"], open_env(b.get("env"), pub, kind=kind, cid="master" if b["from"] == "primary" else b["from"])

def _record(svc, kind, code, agent=None, note=None):
    """The master that keeps the network's records records every step of the market."""
    if svc.m.follower():
        return
    try:
        R.add_event(R.connect(svc.m.dir), kind, agent=agent, cd=code, note=note)
    except Exception:
        pass

def take_result(svc, i, outcome, by=None, states=("offered", "granted", "working", "fetching")):
    """(1.15.3) The end of a job asked here, learnt without the broker's job.done (a broker that lost its ledger knows
    no job any more): set as that event sets it, state "fetching". False when this job's result was taken already."""
    d = svc.m.dir
    with locked(d):
        s = load(d)
        m = s["mine"].get(i)
        if not m or m["state"] not in states:
            return False
        by = m.get("winner") or by
        m.update(outcome=outcome, winner=by, done_by=by, state="fetching")
        save(d, s)
    _record(svc, "job_done", i, outcome, by)
    return True

def seek_results(svc, s):
    """(1.15.3) Jobs asked here that somebody won and no job.done came for: once the sync repo is brought up to date
    (in a thread, at most every RETRY), a finished package (jobs/<id>/out/handback.txt) is taken as done. The file is
    what proves it: a missing out folder would be fetched as an empty result."""
    import master_netdb
    ids = [i for i, j in s["mine"].items() if j["state"] in ("granted", "working") and j.get("winner")]
    if not ids or svc.__dict__.get("jobs_seeking") or now() - svc.__dict__.get("jobs_sought", 0) < RETRY:
        return None
    svc.jobs_seeking, svc.jobs_sought = True, now()
    d = svc.m.dir
    def run():
        try:
            dbs = D()
            with master_netdb._LOCK, Locked(P(d, "dbsync-git")):
                rd = dbs.need_repo(d)
                dbs.fetch_rebase(rd)
                found = [i for i in ids if os.path.isfile(os.path.join(rd, "jobs", i, "out", "handback.txt"))]
            for i in found:
                if take_result(svc, i, "done", states=("granted", "working")):
                    svc.log("market: %s: no job.done came, its finished package is in the sync repo: taken" % i)
                    fetch_bg(svc, i, "out")
        except Exception as e:
            svc.log("market: the sync repo could not be looked at for results (%s): tried again later" %
                    getattr(e, "code", type(e).__name__))
        finally:
            svc.jobs_seeking = False
    th = threading.Thread(target=run, daemon=True)
    th.start()
    return th

def job_broker(s, i):
    """(1.15.0) The broker a job lives on: the broker decides who wins it, so the offer, every bid, note and the
    result go through ONE broker (the one it was put on); None while not known."""
    for k in ("mine", "won", "seen"):
        u = (s.get(k) or {}).get(i, {}).get("broker")
        if u:
            return u
    return None

async def on_event(svc, typ, b):
    d, me = svc.m.dir, seat(svc.m.dir)
    eb = getattr(svc, "evt_broker", None)            # (1.15.0) the broker of this event
    if typ in ("job.offer", "job.note", "job.done"):
        try:
            frm, data = _check(svc, b, {"job.offer": "job", "job.note": "job_note", "job.done": "job_done"}[typ])
        except Refused as r:
            return svc.log("market: %s refused (%s)" % (typ, r.code))
    else:
        frm, data = (b or {}).get("from"), b if isinstance(b, dict) else {}
    i = data.get("job_id")
    if not isinstance(i, str) or not ID_RE.match(i):
        return
    jb = job_broker(load(d), i)
    if eb and jb and eb != jb:                       # (1.15.0) a job's events count only from its own broker
        return svc.log("market: %s of %s came from %s, the job lives on %s: not taken" % (typ, i, eb, jb))
    if typ == "job.offer":
        await hear(svc, i, frm, data.get("stage"), data.get("item"), data.get("link"), eb)
    elif typ == "job.note" and data.get("type") == "received" and str(data.get("code") or "").startswith(AGAIN + ":"):
        await hear_again(svc, i, frm, str(data["code"]), eb)
    elif typ == "job.reopened":
        _record(svc, "job_reopened", i, data.get("stage"))
        s = load(d)
        if frm == me and i in s["mine"]:
            with locked(d):
                s = load(d)
                s["mine"][i].update(state="offered", winner=None, announce_at=now())
                save(d, s)
        with locked(d):                              # (1.10.0) open again: every free master may bid
            s2 = load(d)
            if i in s2["seen"]:
                s2["seen"][i].pop("taken", None)
                save(d, s2)
        if s["won"].get(i, {}).get("state") != "given_back":
            await bid(svc, i)
    elif typ == "job.granted":
        _record(svc, "job_granted", i, data.get("stage"), data.get("to"))
        with locked(d):
            s = load(d)
            if data.get("from") == me and i in s["mine"]:
                s["mine"][i].update(state="granted", winner=data.get("to"), granted_at=now())
            if data.get("to") == me:
                seen, was = s["seen"].get(i) or {}, s["won"].get(i) or {}
                s["won"][i] = {"from": data.get("from"), "stage": data.get("stage"), "item": seen.get("item"),
                               "link": seen.get("link"), "at": now(), "state": "granted", "broker": eb or seen.get("broker") or "",
                               "backs": int(was.get("backs") or was.get("state") == "given_back")}
                s["out"].append({"kind": "job_note", "data": {"job_id": i, "type": "accepted"}, "at": time.time(), "sent": 0})
            save(d, s)
        with locked(d):                              # (1.10.0) the offer is taken: no more bids for it
            s = load(d)
            if i in s["seen"]:
                s["seen"][i]["taken"] = data.get("to") or "?"
                save(d, s)
        if data.get("to") == me:
            fetch_bg(svc, i, "in")
    elif typ == "job.note":
        _record(svc, "job_note", i, data.get("type"), "%s %s" % (frm, data.get("code") or ""))
        with locked(d):
            s = load(d)
            m = s["mine"].get(i)
            if data.get("type") == "cancel":
                # also an offer never seen here is marked: a repeat that comes late must not be bid for
                v = s["seen"].setdefault(i, {"from": frm, "at": now()})
                if v.get("from") == frm:
                    v["closed"] = True               # (1.10.0) the asker took its offer back: never bid again
                    v.pop("forgot", None)
            if m and data.get("type") in ("accepted", "started", "progress") and \
                    m["state"] in ("offered", "granted", "working", "cancelled"):   # a late note never takes a result back
                m["state"] = "working"
                m["winner"] = m.get("winner") or frm     # the grant was missed: taken all the same
                m.setdefault("notes", []).append({"type": data["type"], "code": data.get("code"), "at": now()})
                m["notes"] = m["notes"][-20:]
            save(d, s)
    elif typ == "job.done":
        m = load(d)["mine"].get(i) or {}
        # (1.15.3) a result taken already (seek_results) is not recorded nor fetched a second time when the event comes
        taken = m.get("state") in ("fetching", "done", "received", "closed") and m.get("done_by") == frm
        if not taken or m.get("outcome") != data.get("outcome"):
            _record(svc, "job_done", i, data.get("outcome"), frm)
        with locked(d):
            s = load(d)
            if i in s["seen"]:
                s["seen"][i]["closed"] = True
                s["seen"][i].pop("forgot", None)
                save(d, s)
        s = load(d)
        if i in s["mine"]:
            with locked(d):
                s = load(d)
                s["mine"][i].update(outcome=data.get("outcome"), done_by=frm)
                if not taken:
                    s["mine"][i]["state"] = "fetching"
                save(d, s)
            if taken:
                pass
            elif data.get("link"):
                fetch_bg(svc, i, "out")
            else:
                finish_fetch(svc, i, "out")
    try:
        await send_out(svc)
    except Exception:
        pass

async def hear(svc, i, frm, stage, item, link, eb):
    """An offer of the network arrived: new, or one known here already (announced or put again). A known one stays the
    same entry and record; what only said "the broker knows it no more" or "somebody has it" is lifted."""
    d = svc.m.dir
    with locked(d):
        s = load(d)
        v = s["seen"].get(i)
        new, lifted = not v or v.get("from") != frm, False
        if new:
            s["seen"][i] = {"from": frm, "stage": stage, "item": item, "link": link, "at": now(), "broker": eb or ""}
        else:
            v["again_at"] = now()
            if v.pop("forgot", None):                # closed by a bid answered unknown_job: not over
                v.pop("closed", None)
                lifted = True
            if v.pop("taken", None):                 # unwon again (the reopening was missed here)
                lifted = True
        save(d, s)
    if new:
        _record(svc, "job_offered", i, stage, "%s by %s" % (item, frm))
    if new or lifted:
        await bid(svc, i)

async def hear_again(svc, i, frm, code, eb):
    """A repeated announcement: the offer as in job.offer, from the code and the job's id. Not recorded again."""
    d = svc.m.dir
    part = code.split(":", 2)
    if len(part) != 3 or part[1] not in STAGES or not ITEM_RE.match(part[2]):
        return svc.log("market: repeat of %s not understood" % i)
    s = load(d)
    if frm == seat(d) and not unwon(s["mine"].get(i)):
        return
    won = s["won"].get(i)
    if won and won.get("from") == frm and won.get("state") != "given_back":
        # won here and the asker still announces it: it missed the grant; tell it once more
        data = {"job_id": i, "type": "accepted"}
        with locked(d):
            if not any(x["data"] == data for x in load(d)["out"]):
                save(d, queue(d, "job_note", data))
    try:
        link = job_link(d, i)
    except Refused:
        link = None
    await hear(svc, i, frm, part[1], part[2], link, eb)

BACK_WAIT = (3600, 21600)   # a job given back here may be bid for again 1 hour after the 1st time, 6 hours after the 2nd

def may_bid(j):
    """May this master bid for an offer whose `won` entry is j? Yes when it never won it, or gave it back long enough
    ago; after the third give-back never again (another master's, or the asker's)."""
    if not j:
        return True
    n = int(j.get("backs") or 1)
    return j.get("state") == "given_back" and n <= len(BACK_WAIT) and \
        now() - int(j.get("back_at") or j.get("at") or 0) >= BACK_WAIT[n - 1]

def quiet_of(svc):
    """(1.15.5) The service's memory of a broker that did not answer a market send (None: not kept)."""
    return (getattr(svc, "quiets", None) or {}).get("market")

async def bid(svc, i):
    d = svc.m.dir
    s = load(d)
    j = s["seen"].get(i)
    if not j or j.get("stage") not in STAGES or not may_bid(s["won"].get(i)) or not svc.m.works():
        return
    if j.get("taken") or j.get("closed") or now() - seen_at(j) > KEEP:
        return
    if busy(d, j["stage"]):
        return                                       # (1.10.0) NOT given up: tick() bids again once the stage is free
    with locked(d):
        s = load(d)
        if i in s["seen"]:
            s["seen"][i]["bid_at"] = now()
            save(d, s)
    q = quiet_of(svc)
    r = (await svc.m.send(svc.nc, BID, "job_bid", {"job_id": i}, via=j.get("broker") or None,   # (1.15.0) its broker
                          **({} if q is None else {"quiet": q})))[1]
    over = None                                      # the broker says the offer is over: stop bidding for it
    if r.get("ok") and not r.get("won") and r.get("by"):
        over = ("closed", True) if r["by"] == "cancelled" else ("taken", r["by"])
    elif r.get("code") == "unknown_job":
        over = ("closed", True)
    if over:
        with locked(d):
            s = load(d)
            v = s["seen"].get(i)
            if v:
                if r.get("code") != "unknown_job":
                    v.pop("forgot", None)
                elif not v.get("closed"):
                    v["forgot"] = True               # lifted when the offer arrives again
                v[over[0]] = over[1]
                save(d, s)
    svc.log("market: bid for %s (%s %s): %s" % (i, j["stage"], j.get("item"), "won" if r.get("won") else r.get("by") or
                                               (r.get("code") == "no_answer" and "no_answer: %s" % r.get("detail")) or
                                               r.get("code")))
    return r

def fetch_bg(svc, i, part):
    """The job's files from the sync repo (git is slow: in a thread): jobs-in/<id>/in for the winner, jobs-out/<id>/out
    for the master that asked."""
    import master_netdb
    d = svc.m.dir
    running = svc.__dict__.setdefault("jobs_fetching", set())
    if (i, part) in running:                         # (1.11.1) one fetch of a job's files at a time
        return None
    running.add((i, part))
    def run():
        dbs = D()
        try:
            with master_netdb._LOCK, Locked(P(d, "dbsync-git")):
                rd = dbs.need_repo(d)
                dbs.fetch_rebase(rd)
                src = os.path.join(rd, "jobs", i, part)
                dst = P(d, "jobs-in" if part == "in" else "jobs-out", i, part)
                shutil.rmtree(dst, ignore_errors=True)
                os.makedirs(os.path.dirname(dst), mode=0o700, exist_ok=True)
                dbs.copy_tree(src, dst) if os.path.isdir(src) else os.makedirs(dst, mode=0o700)
            finish_fetch(svc, i, part)
        except Exception as e:
            svc.log("market: the files of %s did not come (%s): tried again on the next round" % (i, getattr(e, "code", type(e).__name__)))
            with locked(d):
                s = load(d)
                (s["won"] if part == "in" else s["mine"]).get(i, {})["fetch_failed"] = now()
                save(d, s)
        finally:
            running.discard((i, part))
    th = threading.Thread(target=run, daemon=True)
    th.start()
    return th

def finish_fetch(svc, i, part):
    d = svc.m.dir
    with locked(d):
        s = load(d)
        if part == "in" and i in s["won"]:
            if s["won"][i]["state"] == "granted":    # (1.11.1) a late or second fetch never reopens a job
                s["won"][i]["state"] = "ready"
            s["won"][i].pop("fetch_failed", None)
        elif part == "out" and i in s["mine"]:
            s["mine"][i]["state"] = "done"
            s["mine"][i].pop("fetch_failed", None)
            s["out"].append({"kind": "job_note", "data": {"job_id": i, "type": "received"}, "at": time.time(), "sent": 0})
        save(d, s)

async def tick(svc):
    """Every round: messages the broker has not taken go again (every 2 minutes); files that did not come are fetched
    again; an offer nobody won is bid for again once the stage is free here."""
    d = svc.m.dir
    if not os.path.exists(P(d, STATE)):
        return
    announce(d)
    await send_out(svc)
    s, t = load(d), now()
    for i, j in s["won"].items():
        if j["state"] == "granted" and t - int(j.get("fetch_failed") or j.get("at") or t) >= RETRY:
            fetch_bg(svc, i, "in")
    for i, j in s["mine"].items():
        if j["state"] == "fetching" and t - int(j.get("fetch_failed") or 0) >= RETRY:
            fetch_bg(svc, i, "out")
    seek_results(svc, load(d))
    # (1.10.0, the user's rule) an offer this master was too busy for when it came is NOT given up: as soon as its
    # stage is free here (the slicer and the challenger ended their flow), every open offer of the network is bid for
    for i, j in sorted(s["seen"].items(), key=lambda x: x[1].get("at") or 0):
        if j.get("taken") or j.get("closed") or not may_bid(s["won"].get(i)) or \
                t - seen_at(j) > KEEP or t - int(j.get("bid_at") or 0) < BID_AGAIN:
            continue
        r = await bid(svc, i)
        if r and r.get("code") == "no_answer":           # (1.15.5) not the other offers one by one as well
            break

async def send_out(svc):
    if getattr(svc, "jobs_sending", False):          # one round at a time (an event and the tick may meet)
        return
    svc.jobs_sending = True
    try:
        await _send_out(svc)
    finally:
        svc.jobs_sending = False

async def _send_out(svc):
    d = svc.m.dir
    s = load(d)
    if not s["out"]:
        return
    subj = {"job": PUT, "job_bid": BID, "job_note": NOTE, "job_done": DONE}
    t = time.time()
    keep, q = [], quiet_of(svc)
    # (1.15.5) the round stops at the first no_answer; what was never tried goes first
    for x in sorted(s["out"], key=lambda x: x.get("sent", 0)):
        if q is not None and hasattr(svc.nc, "urls") and q.all_held(svc.nc.urls()):
            keep.append(x)
            continue
        again = bool(x.get("again"))
        if again and not unwon(load(d)["mine"].get(x["data"].get("job_id"))):
            continue                                 # won, cancelled, done or closed meanwhile: not announced
        if t - x.get("sent", 0) < (ANNOUNCE_EVERY if again else RETRY):
            keep.append(x)
            continue
        # (1.15.0) a job lives on ONE broker: a new offer takes the next broker that is up, once, and keeps it (sent
        # again there, never put on a second broker); everything else goes to the job's broker
        via = x.get("broker") or job_broker(s, x["data"].get("job_id"))
        if not via and x["kind"] == "job" and hasattr(svc.nc, "first_up"):
            held = q.held() if q is not None else set()
            via, conn = await svc.nc.first_up(svc.nc.turn([u for u in svc.nc.urls() if u not in held]))
            if conn is None:
                keep.append(x)
                continue
            x["broker"] = via
            with locked(d):
                s3 = load(d)
                if x["data"]["job_id"] in s3["mine"]:
                    s3["mine"][x["data"]["job_id"]]["broker"] = via
                    save(d, s3)
            s["mine"].setdefault(x["data"]["job_id"], {})["broker"] = via
        r = (await svc.m.send(svc.nc, subj[x["kind"]], x["kind"], x["data"], via=via or None,
                              **({} if q is None else {"quiet": q})))[1]
        if r.get("detail") == "broker_silent":           # not tried: it stays as it was
            keep.append(x)
            continue
        if r.get("code") == "no_answer":
            svc.log("market: %s %s: no answer from the broker (%s): sent again later" % (
                x["kind"], x["data"].get("job_id"), r.get("detail")))
        x["sent"] = t
        if again or x["kind"] == "job":              # the next repeat counts from here
            with locked(d):
                s3 = load(d)
                m = s3["mine"].get(x["data"].get("job_id"))
                if m:
                    m["announce_at"] = now()
                    if x["kind"] == "job" and r.get("ok"):
                        m.pop("forgot", None)
                    elif again and x["kind"] == "job_note" and r.get("code") == "unknown_job":
                        m["forgot"] = True           # put again, with the same id, at the next interval
                    save(d, s3)
        if r.get("ok") or r.get("code") in ("unknown_job", "not_winner", "not_owner", "taken", "bad_job"):
            if not r.get("ok"):
                svc.log("market: %s %s refused (%s)" % (x["kind"], x["data"].get("job_id"), r.get("code")))
            # (1.15.3) a job asked AND won here that the broker forgot: no job.done will ever come, so it ends here
            i = x["data"].get("job_id")
            if x["kind"] == "job_done" and r.get("code") == "unknown_job" and \
                    take_result(svc, i, x["data"].get("outcome"), by=seat(d)):
                if x["data"].get("link"):
                    fetch_bg(svc, i, "out")
                else:
                    finish_fetch(svc, i, "out")
            continue
        keep.append(x)
    with locked(d):
        s2 = load(d)
        new = s2["out"][len(s["out"]):]              # what the CLI added meanwhile
        s2["out"] = keep + new
        save(d, s2)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=["put", "list", "note", "done", "back", "cancel", "result", "close", "clean"])
    ap.add_argument("--dir", default=os.environ.get("QNX_MASTER_DIR", ""))
    ap.add_argument("--stage")
    ap.add_argument("--item")
    ap.add_argument("--files")
    ap.add_argument("--id")
    ap.add_argument("--type", choices=["started", "progress"])
    ap.add_argument("--code")
    ap.add_argument("--outcome", default="done")
    a = ap.parse_args()
    try:
        if not a.dir:
            raise Refused("no_master_dir", "--dir or QNX_MASTER_DIR")
        if a.cmd not in ("put", "list", "clean") and not (a.id and ID_RE.match(a.id)):
            raise Refused("bad_id", "--id j-...")
        if a.cmd == "put":
            out = put(a.dir, a.stage, a.item, a.files or "")
        elif a.cmd == "list":
            out = listing(a.dir)
        elif a.cmd == "note":
            out = note(a.dir, a.id, a.type or "progress", a.code)
        elif a.cmd in ("back", "cancel"):
            out = note(a.dir, a.id, a.cmd)
        elif a.cmd == "done":
            out = done(a.dir, a.id, a.files, a.outcome)
        elif a.cmd == "result":
            out = result(a.dir, a.id)
        elif a.cmd == "close":
            out = close(a.dir, a.id)
        else:
            out = clean(a.dir)
        print(json.dumps(out, sort_keys=True))
    except (Refused, R.Bad) as r:
        print(json.dumps({"ok": False, "code": r.code, "detail": getattr(r, "detail", "")}))
        sys.exit(2)


if __name__ == "__main__":
    main()
