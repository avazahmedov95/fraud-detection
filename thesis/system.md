# How the system works

## One transfer, from start to decision

1. **The payment switch** creates the transfer. Our data generator plays this part
   (`data-generator/kafka_producer.py`). It sends each transfer to Kafka, topic
   `transactions.raw`, keyed by the sender's card so that one sender's transfers
   stay in order.
2. **The Flink job** (`stream-processor/`) reads it. Three copies of the job run
   side by side, each with its own senders.
   - It reads the sender's history from Flink's own memory.
   - It reads the payee's side from Redis: who paid this card in the last hour, day,
     week and month, how much came in over a day, which cards it dealt with, and
     whether any of them belong to confirmed frauds.
   - It computes 28 features (numbers that describe the transfer and its context)
     and runs 11 hard rules.
   - The model gives a risk score from 0 to 1. It is five LightGBM models averaged
     into one, run inside Flink as an ONNX file.
   - The decision:
     - **hold** (REVIEW) when the risk is at or above the cut-off, or when a rule
       the regulator requires fired (STRUCTURING);
     - **second look** when the risk is just under the cut-off;
     - otherwise **allow**.
   - Every decision goes to the topic `transactions.scored`, with its 28 feature
     values and the time each step took.
3. **The second look** (`second-look/`). Transfers just under the cut-off, about 1
   in 1,000, go to a second model, TabPFN. It learns from every known fraud and from
   honest transfers that look like fraud. It answers in about 0.3 seconds. If it
   sees fraud, the transfer is held; otherwise it goes. If it does not answer within
   5 seconds, or is down, the transfer is held for the analyst.
4. **The sink writer** (`sink-writer/`) writes every decision to ClickHouse and adds
   it to the audit chain. For every hold it opens a case with the reasons in words:
   which features pushed the risk up, taken from the model's own trees.
5. **The analyst** (`demo/`: the demo page or the command line) blocks a held
   transfer as fraud or releases it as a false alarm. A verdict can be corrected,
   and a client's report of a fraud the system let go can be recorded. A confirmed
   fraud puts the payee's card on the list of confirmed fraud accounts in Redis, and
   the model sees it on the next transfers from or to that card.
6. **Retraining** (`ml/retrain.py`, the retrainer service). Every week it trains a new
   model on the logged decisions, with the labels the analysts and clients gave. It
   sets the new model's alert level for as many alerts as the current one and
   compares the two by F1 on decisions made at least a week ago, when clients'
   reports have come in, and reports which features have changed since training
   (drift). The new model counts as better only if its F1 is higher in at least 95%
   of 1,000 random redraws of those decisions, so one lucky fraud does not decide.
   The demo's replays of the test days are left out of the training.
   Each run shows in Grafana; a person reads it there and decides whether to switch
   the new model on.

The system never blocks a transfer by itself. A person does.

## The parts

| Part | What it does | Built with |
|---|---|---|
| data generator | people, transfers and fraud; plays the payment switch | Python |
| Kafka | the queues between the parts | Apache Kafka |
| Flink job | features, rules, model, decision | PyFlink, ONNX Runtime |
| Redis | the payee's side and the confirmed fraud accounts | Redis |
| second look | a second model for transfers just under the cut-off | Python, TabPFN |
| sink writer | stores decisions, the audit chain and the cases | Python, ClickHouse |
| ClickHouse | the warehouse: decisions, audit log, cases, retraining runs | ClickHouse |
| demo page | the live system, the analyst's queue, the results | Python, HTML |
| retrainer | a new model every week, switched on by a person | Python, LightGBM |
| Grafana | dashboards over ClickHouse | Grafana |

## The 28 features

- **The sender's own history (11):** the amount; the amount against the sender's
  usual amount and spread; whether the payee is new; transfers in the last 10
  minutes and hour; different payees in 10 minutes; transfers just under the
  reporting threshold in an hour; time since the last transfer; share of the daily
  limit used; the hour of day.
- **The payee's side (2):** how many different people paid this card in the last
  hour, and how much money came in.
- **Region (1):** whether the sender is away from their usual region.
- **App session (2):** whether there was a call during confirmation, and how long the
  confirmation took against the person's own usual time.
- **Counterparties over a day and a week (9):** how many people paid the payee, how
  many people the sender paid, and how long ago the sender's own account was last
  paid (money in, then money out is the mule pattern); over the last day, how much
  money came into the payee, how many of its payers had not paid it for a month,
  how many payees the sender paid for the first time, and how much went to them.
- **Confirmed fraud accounts (3):** whether the payee or the sender was in a
  confirmed fraud, and how many of the payee's contacts of the last week were.

## The 11 rules

| Rule | Fires when |
|---|---|
| NEW_PAYEE_HIGH_AMOUNT | a new payee gets more than 3 times the sender's usual amount, and over 2,000,000 UZS |
| VELOCITY | more than 5 transfers in 10 minutes |
| DISTINCT_PAYEE_BURST | more than 5 different payees in 10 minutes |
| STRUCTURING | 3 or more transfers in an hour just under the 10,000,000 UZS threshold |
| DAILY_LIMIT_BREACH | more than 100,000,000 UZS in a day |
| MONTHLY_LIMIT_BREACH | more than 412,000,000 UZS in 30 days (1,000 BCV, from which the Central Bank watches transfers) |
| AMOUNT_DEVIATION | an amount far above the sender's usual (more than 4 standard deviations) |
| GEO_ANOMALY | a transfer from a region other than the sender's usual one |
| IMPOSSIBLE_TRAVEL | the sender would have to travel faster than 900 km/h between regions |
| COACHED_SESSION | a call during confirmation, and a much slower confirmation than usual |
| MULE_FAN_IN | 6 or more different people pay one card within an hour |

The rules also name the type of an alert, for example "account takeover".

## When something breaks

- **Redis is down:** the job keeps deciding. The payee-side features read as
  "nothing seen", and the job tries Redis again every 5 seconds.
- **ClickHouse is down:** decisions still go out. The sink writer waits, and stores
  them when ClickHouse is back; a held transfer never loses its case.
- **The second look is down:** the job holds the transfers just under the cut-off
  itself.
- **A part crashes:** Flink saves its state every 2 seconds and restarts from there.
  A few transfers may be decided twice; none is lost.
- **A broken message:** it is dropped and counted, so one bad record cannot stop the
  stream.

## Records and security

- **The audit chain.** Each stored decision carries a hash of its own content and of
  the record before it. Changing, deleting or reordering a record breaks the chain,
  and `run.ps1 verify-audit` finds the break. Deleting the newest records, or
  rewriting the chain from some point on, shows only against its last hash kept
  outside the database, which `verify-audit` prints. The services write as a user
  that can only add and read rows. A hash of the raw transfer is taken when it
  enters, so a decision cannot be matched to a different transfer.
- **Encryption.** Messages can be encrypted (AES-256-GCM), and Kafka can require
  certificates on both sides (mutual TLS). Decrypting a message takes about 0.01
  ms, and encryption makes it about 40% bigger (16 October). With
  `PAYLOAD_REQUIRE_ENCRYPTED=1` the job refuses an unencrypted message.
- **Access.** Every service listens only on this computer; the demo page answers
  only to the names localhost and 127.0.0.1.
