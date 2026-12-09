# ml

Trains the model the Flink job uses. `dataset.py` runs the generated data through
the job's own feature code (`stream-processor/features.py`), so the model learns
from exactly the numbers it will see in the live system.

| File | What it does |
|---|---|
| `dataset.py` | runs the data through the job's features and rules: the training table |
| `train.py` | trains five LightGBM models on the earliest 64% of rows, sets the REVIEW cut-off where F1 is highest on the next 16%, and measures on the last 20%; `--served` measures a promoted model there |
| `committee.py` | merges the five models into the one the job uses |
| `export_onnx.py` | saves that model as ONNX for Flink and checks that it gives the same answers |
| `manifest.py` | records what the served model was built from: data, features, files |
| `second_look.py` | chooses the second look's band and the examples TabPFN learns from |
| `seed_confirmed.py` | loads the confirmed fraud accounts from the history into Redis |
| `retrain.py` | trains a new model on the logged decisions and people's verdicts, compares it with the current one and reports drift; the retrainer service runs it every week |
| `tests/` | `python -m pytest ml -q` |

## Run

```bash
python train.py          # model.joblib, thresholds.json, feature_names.json, metrics.json
..\run.ps1 export-model  # export_onnx.py in a container: model.txt, model.onnx, manifest.json
python second_look.py --cache models_matrix.npz --tabpfn-model <checkpoint>
python seed_confirmed.py # with the stack up
..\run.ps1 retrain       # once, by hand; the retrainer service runs it every week
..\run.ps1 promote-model # switch the new model on
```

`export_onnx.py` runs in a container (`infra/ml/Dockerfile`); a failed check leaves
the served model as it was. `second_look.py` runs in `.venv-models`, where TabPFN is
installed. Then `run.ps1 resume-job` makes the job use the new model, cut-off and
band.

## Results on the held-out days

The main dataset (`data-generator`) has 500,000 transfers. The last 100,000 (the
last six days) are kept for testing; 233 of them are fraud. `models/metrics.json`
holds the exact figures.

| metric | model | rules only |
|---|---|---|
| ROC-AUC | 0.992 | - |
| PR-AUC | 0.671 | - |
| precision at REVIEW | 0.781 | 0.004 |
| recall at REVIEW | 0.567 | 0.167 |
| F1 at REVIEW | 0.657 | - |

Recall by fraud type (at REVIEW): STRUCTURING 61.7%, APP 30.1%, ATO 75.6%, MULE 61.3%.
This run: cut at REVIEW = 0.2724.

The model reads 28 features (`stream-processor/capabilities.py`): three come from
the memory of confirmed fraud accounts, four look at the last day.

## The second look

`second_look.py` takes the 100 highest risk scores just under the cut-off (0.0487 to
0.2724) as the band, and chooses TabPFN's own cut-off inside it (0.2627). TabPFN
learns from two parts of the training data, each with every fraud and with honest
transfers the model ranks just under its alert level (the next 3% of the rows, by
out-of-fold scores): they look like the band, while random ones are nearly all
plainly honest. On the held-out days the band holds 138 transfers and 37 of the
frauds the model misses; the second look holds 52 of them, 23 of them fraud.
Lowering the cut-off to give the same 52 alerts would catch 21 -
**recall 56.7% -> 66.5% for alerts 169 -> 221**.

On 20 fresh datasets (seeds 201-220, 3,642 test frauds), averages with 95% intervals:

| system | recall | precision | F1 | alerts | caught |
|---|---|---|---|---|---|
| the model alone | 59.9% ± 2.3 | 74.4% ± 3.5 | 66.0% ± 1.4 | 2,963 | 2,179 |
| a cut-off lowered to as many alerts | 65.4% ± 2.1 | 65.5% ± 3.3 | 65.1% ± 1.5 | 3,681 | 2,381 |
| **the second look** | **67.3% ± 1.8** | 67.6% ± 3.6 | **67.1% ± 1.6** | 3,681 | **2,452** |

The second look beats a lowered cut-off on all 20 datasets, F1 +2.0 [+1.4, +2.6].

## Retraining on people's decisions

Every decision is stored with its feature values (`features` in
`fraud.transactions_scored`), and every verdict and client's report in
`fraud.cases`. Every week the retrainer service runs `retrain.py`
(`RETRAIN_EVERY_HOURS`, 168 by default; `run.ps1 retrain` runs it once):

1. It reports drift: for each feature, how far it has moved since training (the
   population stability index; over 0.25 means it has moved).
2. It trains the same five-model committee on the rows the current model was fitted
   on plus the logged decisions, where fraud means a person confirmed it. The rows
   that set the cut-off stay unseen: after a promotion the second look's band is
   chosen on them. The demo's replays of the held-out days are left out: a promoted
   model is measured on those days.
3. It sets the new model's cut-off so that it raises as many alerts as the current
   one.
4. It compares the two by F1 on decisions made at least a week ago, when clients
   have had time to report missed frauds: the latest fifth of those, which neither
   model learned from. On newer decisions the known frauds would be mostly the ones
   the current model held, and the comparison would favour it. The new model counts
   as better only if its F1 is higher in at least 95% of 1,000 random redraws of
   those rows: with 30 known frauds, one fraud moves F1 by about 3 points, so a
   single comparison can be luck.

It saves the new model in `models/candidate/` and changes nothing else. Each run's
outcome goes to `models/retrain_status.json`, which the demo shows, and to
`fraud.retrain_runs`, which Grafana shows. A person reads it there and switches the
new model on with `run.ps1 promote-model`: it measures the model on the held-out
days (`train.py --served`; the figures above then change), exports it, chooses the
second look's band again and restarts the job. If a step fails, it stops and puts
the served model's files back.

On six fresh datasets (seeds 201-206) the bank's history (the first 40%) has no
examples of one fraud scheme. On the next 40% the bank learns of a fraud only from
an analyst's confirmation (a day later) or a client's report (half of them, a week
later). The last 20% is the test, both models at the same number of alerts. The
retrained model beat the old one in all 30 runs:

| new scheme | known to the bank | PR-AUC, old | retrained | all known | its frauds caught: old -> retrained (all known) |
|---|---|---|---|---|---|
| none | 53% | 0.596 | 0.664 | 0.667 | - |
| mules | 43% | 0.518 | 0.595 | 0.609 | 13 -> 26 of 264 (35) |
| APP | 46% | 0.540 | 0.628 | 0.648 | 36 -> 58 of 375 (76) |
| account takeover | 46% | 0.480 | 0.572 | 0.604 | 57 -> 74 of 272 (89) |
| structuring | 44% | 0.501 | 0.612 | 0.639 | 15 -> 54 of 211 (78) |

It catches 1.8 times as many frauds of a new scheme: 212 against 121 of 1,122.
Knowing every fraud would catch 278; the gap is the labels a bank never gets.
