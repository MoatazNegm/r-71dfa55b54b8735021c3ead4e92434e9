# Task: announce an unwon job offer again

## Fault
`tools/master_jobs.py`, `put`: an offer is announced to the other nodes once (event `job.offer`). A node that was
away at that moment never learns of it, never bids, and the offer waits for ever.

Already there, do NOT build it again: a node that HAS seen an offer bids again once its stage is free (`tick`,
`BID_AGAIN`).

## Wanted
An offer asked here that has no winner is announced again at an interval, until it is won, cancelled or closed.

Set `ANNOUNCE_EVERY = 600` (seconds) as a module constant in `master_jobs.py`, read at each use.

1. Same job id. A node that knows the offer treats the repeat as the same one: no second row in `seen`, no second
   `job_offered` record, no second result, and its `bid_at` is not reset. A node that never saw it learns it from the
   repeat (id, stage, item, link, the broker it came from) and bids by itself, at once when its stage is free, later
   by `tick` when not. The files are found as usual once it wins.
   A `closed` mark has two kinds of source and they are not alike. One that came from a bid answered `unknown_job`
   (the broker forgot the job, the offer is not over) is lifted when the same offer arrives again, by a repeat or a
   re-put: the node bids again when free. One that came from a cancel, a result (`job.done`) or a bid answered
   `cancelled` stays.
   An offer given back (`job.reopened`: unwon again) is announced again as well, and reaches also a node that saw the
   grant (`taken` mark) but was away for the reopen: the repeat lifts its `taken` mark and it bids when free.
2. Never two winners: the broker's first bid decides. An offer that is won, cancelled, done or closed is not
   announced again, also not by a repeat that was already queued when that happened. A repeat never makes a node
   bid for an offer whose cancel it saw.
3. The repeat survives a restart of the service (only what is in `jobs.json` counts; no memory-only timers) and
   does not flood: at most one message to the broker per offer and interval, none in the first interval after `put`,
   and none queued while an earlier one for that offer still waits for the broker.
4. The broker is NOT changed. Read CONTRACT.md: it accepts a second `job` put with a known id (`ok, known`) but
   emits no event, so putting again announces nothing. Use a message it does relay for an unwon offer (see
   `h_job_note` in `tools/broker_stub.py`). Keep in mind:
   - that same kind of message has a normal use today (the asker confirms it has the result, no `code`): that use
     must keep working, and the two must be told apart;
   - a repeat must not add a row to the records each interval on the node that keeps them;
   - the broker forgets a job after 7 days, or when its ledger is lost, and then answers `unknown_job`: the offer
     must still reach the others (a new `job` put with the SAME id is accepted then and emits `job.offer`), and a
     node that knew it already must again treat it as the same offer (rule 1);
   - nodes running the old program receive the repeat too: it must be harmless to them;
   - `code` must match `^[A-Za-z0-9_.:-]{1,64}$`. It must work for every stage in `STAGES` and every item up to 40
     characters. A longer item that does not fit may go without the repeat, but must cause no error, no malformed
     message and no harm to other offers.
   - a repeat keeps an offer alive for a node: an offer still repeated must not be ignored as older than `KEEP`.

## Success
- New check `tools/slice_check_reoffer.py --dir <new dir>` in the style of `tools/master_selftest_market.py`
  (lines `PASS`/`FAIL`, exit 1 on a fail), covering points 1 to 4. It runs on the stubs of this tree only: it is
  for this task and is NOT taken into the real code.
- `tools/master_selftest_market.py` passes unchanged.
- Change only `tools/master_jobs.py` (plus the new check file). No version change. Standard library only.

## Hand back
The change, the output of both checks, and one sentence saying which message you used and why.
