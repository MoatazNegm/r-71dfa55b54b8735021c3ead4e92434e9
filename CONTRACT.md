# Contract: what is around master_jobs.py

All files under `tools/` except `master_jobs.py` and the self-tests are STUBS. Do not change them; the real modules
have the same names and signatures.

## Broker (`broker_stub.Broker`; the job rules are the real broker's)
The node sends with `await svc.m.send(nc, subject, kind, data, via=..., quiet=...)` -> `(None, reply)`.
| kind | data keys (no others) | reply | event to EVERY node (also the sender) |
|---|---|---|---|
| job | job_id, stage, item, link, size, need | new: `{ok, offered}`; known id: `{ok, known}` | new only: `job.offer` `{from, env}` |
| job_bid | job_id | `{ok, won, by}`; `unknown_job` | first bid only: `job.granted` `{job_id, to, from, stage}` |
| job_note | job_id, type, code (optional) | `{ok}`; `unknown_job`, `not_owner`, `not_winner`, `taken`, `bad_job` | `job.note` `{from, env}`; type back also `job.reopened` |
| job_done | job_id, outcome, link | `{ok}`; `unknown_job`, `not_winner` | `job.done` `{from, env}` |

`type`: accepted, started, progress, received, cancel, back. `env` is the sender's signed envelope; its data is the
data sent, unchanged (`open_env`). A node that is away gets no events (`node.away = True` in the stub). No answer
from the broker: `{ok: False, code: "no_answer"}`. The broker forgets jobs after 7 days (`Broker(clock=...)`).

## Job data
The files of job `<id>` lie in the shared repo under `jobs/<id>/in`; `link` is `{"repo": repo_name(d), "path":
"jobs/<id>/in"}`, and `repo_name` gives the same name on every node.

## Time in tests
`master_jobs` takes time from its names `now` and `time.time`: a test may replace `J.now` and `J.time`.
