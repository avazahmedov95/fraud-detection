# stream-processor

The PyFlink job that decides every transfer before it settles. It reads
`transactions.raw`, keeps each sender's history in Flink state (forgotten after 90
days of silence, `SENDER_STATE_TTL_DAYS`) and each payee's side in Redis, computes
28 features, runs 11 hard rules, scores the model (ONNX) and decides: ALLOW, REVIEW
(held for the analyst) or SECOND_LOOK (just under the cut-off, sent to TabPFN in
`second-look/`). Every decision goes to `transactions.scored` with its feature
values, where the sink writer opens a case for each hold.

| File | What it does |
|---|---|
| `fraud_job.py` | the job: read, state, Redis, features, rules, model, decision, stage times |
| `features.py` | the 28 features; training replays the same code (`ml/dataset.py`) |
| `rules.py` | the 11 hard rules and the sender and payee state they read |
| `fusion.py` | the decision from the model's score and the rules, and the alert's type |
| `capabilities.py` | what the bank can observe, and so which features and rules are on |
| `receiver_store.py` | the payee's side in Redis: its transfers of the day, its payers of the month and who is new among them, contacts, confirmed fraud accounts |
| `geo.py` | region coordinates and distances for GEO_ANOMALY and IMPOSSIBLE_TRAVEL |
| `payload_crypto.py` | AES-256-GCM payloads, when `PAYLOAD_KEY_HEX` is set (`PAYLOAD_REQUIRE_ENCRYPTED=1` refuses plain ones); the generator encrypts with it |
| `config.py` | windows, thresholds, topics, Redis keys |
| `tests/` | `python -m pytest stream-processor -q` |

## The decision

A transfer is held when the model's risk is at or above the cut-off chosen in
training (`thresholds.json`), or when a rule the regulator requires fired
(STRUCTURING). The daily and 30-day limits do not hold alone: over a bank's limit the
client confirms with a one-time code. Just under the cut-off it waits for the second
look; when the second look is not answering, the job holds it itself. The system
never blocks on its own: a person blocks or releases what it holds. The other rules
name the alert's type and give the analyst a reason.

## Capabilities

`capabilities.py` is the one place that decides which features and rules are on;
the feature vector follows its order, so changing a mode means retraining.

```
CAP_RECEIVER_VELOCITY=on|off      payee fan-in over the hour (Redis)
CAP_GEO_TELEMETRY=on|off          the operation's region
CAP_SESSION_TELEMETRY=on|off      a call during confirmation, confirmation time
CAP_PAYEE_IDENTITY=card|pinfl     what the payee is keyed by
CAP_COUNTERPARTY_HISTORY=on|off   counterparties per day and week
CAP_CONFIRMED_CASES=on|off        confirmed fraud accounts (Redis) and their contacts
```

When Redis is down the job keeps deciding: the payee-side features read as nothing
seen, and the confirmed accounts as none.

## Speed

Three copies of the job run side by side (`JOB_PARALLELISM`), each handing Python a
bundle at least every 20 ms (`PY_BUNDLE_TIME_MS`). State saves are unaligned, so no
copy waits for the others, and a silent sender is forgotten by a daily timer. On 12
November, on mains power, 99 of 100 decisions stayed under the 300 ms target up to
100 transfers a second in three repeats (p99 114-128 ms); at 150 a second p99 was
324-339 ms. On 15 October the same job on the same laptop kept the target at 200 (p99
155-268 ms). The job's own work is about 4 ms a transfer; the rest is the wait
between Kafka and Python (`thesis/results.md`, Speed).

## Run

`run.ps1 submit-job` (empty state) or `resume-job` (from the newest checkpoint)
ships these modules with `--pyFiles`; `run.ps1 serve-prep` first copies
`model.onnx`, `thresholds.json` and `second_look.json` from `ml/models`.
