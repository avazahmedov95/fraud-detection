# Results

The latest measurement of each part of the system. All data comes from our
generator (`data.md`), so these are design targets, not results from a real bank.
Older measurements are in git (`README.md`).

## Quality on the main dataset

The last six days of the main dataset: 100,000 transfers, 176 of them fraud, which
the model never saw while learning.

| | recall | precision | F1 | alerts | fraud caught |
|---|---|---|---|---|---|
| model | 69.9% | 75.0% | 72.4% | 164 | 123 |
| model + second look | 77.8% | 74.1% | 75.9% | 185 | 137 |

The second look holds 21 more transfers, 14 of them fraud. Lowering the cut-off to
the same 21 alerts would catch 7. By type, the model catches structuring 86%,
account takeover 86%, mules 60% and APP 56%.

## Money held

The same six days in money, from the generated amounts: 33.4 billion UZS in all,
499.4 million of it in the 176 frauds. Only the victims' money counts: APP, account
takeover and mules, 147 frauds with 269.5 million UZS. Structuring (229.9 million in
29 transfers) is the client's own money split under the threshold, so holding it
saves no one's money; the system holds 93.3% of it. The rules alone are the job with
no model (31 October and 7 November).

| | alerts | victims' money held, million UZS | share of victims' money | honest transfers held |
|---|---|---|---|---|
| rules alone | 2,379 | 57.8 | 21.4% | 2,354 |
| model | 164 | 189.1 | 70.1% | 41 |
| model + second look | 185 | 209.0 | 77.5% | 48 |

By type, with the second look: account takeover 96.5%, mules 83.0%, APP 59.0%. Only
25 of the rules' 2,379 alerts are fraud. An analyst's hour costs about 94,000 UZS
(16.6 million UZS a month in finance and insurance in 2025, Statistics Agency,
siat.stat.uz/data/464; 176 hours). One alert of the system holds 1.13 million UZS of
the victims' money, so the alerts pay for themselves unless a case takes more than
12 hours; one alert of the rules alone holds about 24,000 UZS, about 15 minutes.

## Quality on 20 fresh datasets

One test of 176 frauds moves by a case or two either way, so on 15 October we
repeated it on 20 datasets with new seeds (201-220, 3,901 test frauds), never used
while building the system. Averages with 95% intervals:

| | recall | precision | F1 | alerts | fraud caught |
|---|---|---|---|---|---|
| model | 64.5% ± 2.5 | 78.3% ± 3.6 | 70.3% ± 1.7 | 3,238 | 2,515 |
| cut-off lowered to as many alerts | 70.7% ± 1.9 | 69.6% ± 3.5 | 69.8% ± 2.1 | 3,988 | 2,756 |
| model + second look | 72.9% ± 1.8 | 71.8% ± 3.5 | 72.0% ± 2.1 | 3,988 | 2,842 |

The second look beats a lowered cut-off on 17 datasets and ties on 3: F1 +2.2
[+1.6, +2.8]. Against the model alone it gives eight points of recall for six and a
half of precision.

The four day-level features (money into the payee, payers new to it, the sender's
first-time payees and the money sent to them) were added on 13 October. On 20
earlier datasets they raised the model's F1 on every one, by 2.6 points [2.0, 3.2].

## Other models

Eight kinds of model on the same rows of the main dataset, 31 October: the 28
features, 320,000 rows to learn, 80,000 for the cut-off, 100,000 to test, each
model's cut-off where its F1 is highest. Time is a batch in Python on the laptop,
not the live job.

| model | PR-AUC | recall | precision | F1 | ms for 1,000 transfers |
|---|---|---|---|---|---|
| LightGBM, five models (served) | 0.733 | 69.9% | 75.0% | 72.4% | 18.1 |
| XGBoost | 0.736 | 72.7% | 69.9% | 71.3% | 0.8 |
| sklearn boosting | 0.710 | 71.6% | 68.5% | 70.0% | 9.1 |
| random forest | 0.710 | 67.0% | 69.0% | 68.0% | 3.6 |
| logistic regression | 0.516 | 48.9% | 66.7% | 56.4% | 0.5 |
| RBF SVM, 40,569 rows to learn | 0.531 | 63.6% | 48.9% | 55.3% | 118.1 |
| linear SVM | 0.400 | 35.8% | 64.3% | 46.0% | 0.6 |

The tree models are close and far ahead of the rest, and LightGBM and XGBoost are
level, so the model stays. sklearn boosting has the served model's settings; without
the L2 penalty it falls to PR-AUC 0.42.

TabPFN learns from at most 5,000 rows on a CPU and would need about 5 hours to score
these rows at the speed in the table below (a first probe of 1,000 rows, start-up
included, said 9), so it is compared on a small sample: 5,000 rows to learn, 3,176 to test,
with all the fraud (5.5% fraud, so compare the models with each other only):

| model | PR-AUC | recall | precision | ms for 1,000 transfers |
|---|---|---|---|---|
| TabPFN | 0.986 | 95.5% | 91.3% | 98,881 |
| LightGBM, five models (served) | 0.949 | 93.8% | 82.5% | 29.0 |
| sklearn boosting | 0.949 | 92.0% | 87.1% | 12.6 |
| random forest | 0.943 | 93.8% | 78.2% | 26.5 |
| XGBoost | 0.940 | 91.5% | 85.6% | 1.3 |
| RBF SVM | 0.933 | 90.3% | 74.0% | 52.5 |
| logistic regression | 0.889 | 92.0% | 64.5% | under 0.1 |
| linear SVM | 0.874 | 88.1% | 71.8% | under 0.1 |

TabPFN has the strongest score and is far too slow for every transfer, which is why
it is the second look and not the main model.

## What each data source adds

Five fresh datasets (seeds 301-305), 16 October. The system's recipe each time, with
one data source's features left out, or with a signal the model does not use added.
Averages:

| | PR-AUC | F1 | PR-AUC against all 28 |
|---|---|---|---|
| all 28 features | 0.748 | 71.7% | - |
| without the payee's fan-in over the hour | 0.737 | 70.0% | -0.011 |
| without counterparties over a day and a week | 0.664 | 64.7% | -0.083 |
| without the memory of confirmed accounts | 0.696 | 66.1% | -0.052 |
| without all three: the payee's side | 0.555 | 55.6% | -0.193 |
| without the app's session signals | 0.728 | 70.0% | -0.019 |
| without the region | 0.745 | 71.9% | -0.003 |
| with a family link added | 0.757 | 72.7% | +0.009 |
| with a device new to the sender added | 0.747 | 71.9% | 0.000 |

Each of the first five lowered PR-AUC on all five datasets. The region and a new
device change nothing. A family link adds about one point of F1 [+0.2, +1.8], but a
sending bank rarely knows who is family. The region still serves one rule:
IMPOSSIBLE_TRAVEL held 7 of 38,966 legitimate moves between regions, and 5 of the 7
came beside a takeover the label calls normal (a tenth of fraud is never reported).

## Amounts as large as real ones

Our people's usual amount, about 133,000 UZS in the middle, is our figure. Real P2P
transfers are larger: in 2025, 46.1% of them were under 1 million UZS (Central Bank
of Uzbekistan, Telegram, 20 February 2026, t.me/centralbankuzbekistan/12821), against
95.7% of our normal transfers. `generator.py --cbu-amounts` draws each person's usual
amount from the Central Bank's eight bands with the same random draws, so the people,
transfers and fraud stay the same and only the normal amounts change. Their middle
moves from about 146,000 to 1.6 million UZS, and each band is within 2 points of the
Central Bank's. The fraud amounts are not changed. The system's recipe on both, 10
November:

| | F1, our amounts | F1, real-sized | PR-AUC, our amounts | PR-AUC, real-sized |
|---|---|---|---|---|
| main dataset | 72.4% | 67.8% | 0.733 | 0.669 |
| seeds 301-305, average | 71.7% | 67.4% | 0.748 | 0.687 |

F1 fell on all five datasets, by 4.3 points on average [-8.8, +0.1]; PR-AUC fell by
0.061 [-0.092, -0.030]. Structuring suffers most (84.3% caught, then 64.5%), because
many honest transfers now also sit just under 10 million. APP falls from 52.9% to
48.1%, account takeover from 86.9% to 83.8%, mules from 56.8% to 54.2%. The rules
alone catch 97 of the 948 frauds instead of 162. So our amounts make the figures a few
points better than real-sized ones would; the payee's side (16 points) matters far
more.

## A test transfer first

An APP fraudster can have the victim send 10,000 UZS to the payee first; the payee
is then no longer new. On the main dataset the served model then holds 1 of the 63
APP frauds instead of 35. On the five fresh datasets, each with its own model, it
holds 165 of 312 (53%) without the test transfer, 35 (11%) with one 10 minutes
before, 51 (16%) with one a day before.

## A month through the running system

On 14-15 October a new month went through the running system: 500,000 transfers, 929
of them fraud, from people and cards the system had never seen, at 100 a second. A
script played the analyst: a day after each hold it gave the true verdict. Half of
the clients reported a missed fraud a week later.

| days | frauds caught | holds | holds that were fraud |
|---|---|---|---|
| 1-10 | 211 of 320 (66%) | 460 | 46% |
| 11-20 | 248 of 327 (76%) | 371 | 67% |
| 21-31 | 202 of 282 (72%) | 300 | 67% |
| the month | 661 of 929 (71%) | 1,131 | 58% |

At first every sender and payee is new. As their history and the memory of
confirmed fraud accounts grow, false holds fall from 249 in the first ten days to 98
in the last eleven. The bank learned of 721 of the 929 frauds (78%): the analyst
confirmed 652, clients reported 69.

A model retrained on these labels was about as good as the served one (F1 72.4%
against 71.4% on the true answers, the same 90 frauds caught at 122 alerts), so the
served model stays: a month of fraud types the model already knows adds little.
The test also showed two faults in the retrainer, both fixed: it compared the models
on decisions too new for clients' reports, which favours the served model; and it
learned from the rows where the served model's cut-off was set, which broke the
second look's band after a switch.

## Retraining when fraud changes

Six fresh datasets (seeds 201-206). In each, the bank's history (the first 40%) has
no examples of one fraud scheme. On the next 40% the bank learns of a fraud only
when an analyst confirms a hold (a day later) or a client reports a missed one (half
of them, a week later). On the last 20% the old and the retrained model are compared
at the same number of alerts. Averages, 15 October:

| new scheme | known to the bank | PR-AUC, old | retrained | all known | its frauds caught: old -> retrained (all known) |
|---|---|---|---|---|---|
| none | 67% | 0.678 | 0.732 | 0.746 | - |
| mules | 54% | 0.540 | 0.644 | 0.710 | 10 -> 24 of 337 (59) |
| APP | 55% | 0.620 | 0.682 | 0.727 | 46 -> 72 of 401 (94) |
| account takeover | 56% | 0.596 | 0.694 | 0.741 | 45 -> 91 of 234 (160) |
| structuring | 55% | 0.574 | 0.687 | 0.737 | 45 -> 123 of 273 (186) |

The retrained model was better in all 30 runs. It caught 310 frauds of a new scheme
against 146, 2.1 times as many; 499 if every fraud were known. The gap is the labels
a bank never gets.

## The memory on IBM AML

IBM AML with the analysts' verdicts played out from its labels the way a bank learns
them: the whole file, 22 of the 28 features plus the memory of confirmed accounts,
five runs, 21 October. Before the test fifth every laundering is known a day later;
in it, a held one is confirmed a day later and half of the missed ones are reported
a week later.

| | recall | precision | F1 | alerts |
|---|---|---|---|---|
| the model alone | 44.1% | 90.5% | 59.3% | 877 |
| with the memory, as a bank learns | 53.3% | 81.6% | 64.4% | 1,173 |
| with the memory, every laundering known | 54.3% | 80.5% | 64.8% | 1,212 |

The memory raised F1 in all five runs, by 3.7 to 6.3 points. It is not only a longer
queue: at the same 1,173 alerts the model alone catches 893 laundering, the memory
957.

## Public datasets

The model trained on each dataset itself, with the 22 of the 28 features it can
supply (`validation/README.md`): PaySim F1 38.7% (13 October), IBM AML 58.3% in one
run (21 October; for information only: its accounts include banks and companies).

At a 2% alert budget an analyst checks the 2% riskiest transfers of the test part.
The published PaySim model reports its result this way, so PaySim is scored here on
all its transactions, as that model was:

| data | alerts | fraud caught | alerts that are fraud |
|---|---|---|---|
| our data (the last six days) | 2,000 | 98.9% (174 of 176) | 8.7% |
| PaySim, all transactions | 3,229 | 48.4% (891 of 1,840) | 27.6% |
| the published PaySim model | 3,246 | 49.4% (916 of 1,854) | 28.2% |
| IBM AML | 20,313 | 83.5% (1,500 of 1,797) | 7.4% |

On our data 2% is far more alerts than there are frauds, so almost all fraud is
inside.

IBM AML measured as its paper does (Altman et al. 2023, `related-work.md`): the
whole file, 60/20/20 by time, F1 on laundering, five runs, our cut-off chosen on the
middle 20%:

| model | F1 on HI-Small |
|---|---|
| boosted trees on the file's own columns, published | 19.8, 21.3 |
| graph neural networks, published (GIN, GIN + EU, PNA) | 28.7, 47.7, 56.8 |
| this project | 59.3 ± 1.0 |
| GFP with boosted trees, published | 60.5-64.8 |

## Speed

From a transfer's arrival to the decision, in milliseconds, on mains power, 15
October. The target is 300 ms. Three repeats at each rate:

| transfers a second | mean | p99 |
|---|---|---|
| 10 | 26-31 | 46-50 |
| 50 | 27-34 | 58-71 |
| 100 | 42-43 | 86-90 |
| 150 | 51-80 | 112, 141, 425 |
| 200 | 62-79 | 143-255 |

The job's own work is about 3 ms a transfer and the model 0.4 ms of it; the rest is
the wait between Kafka and Python. One repeat at 150 a second reached 425 ms: for 4
seconds two saves of the job's state took 200 and 370 ms instead of about 20. To
find the cause we ran the job in four versions, three repeats each:

| version of the job | p99, 150 a second | p99, 200 a second | saves over 150 ms | rules and memory, ms |
|---|---|---|---|---|
| keeps every sender; saves wait for all three copies | 107-147 | 157-654 | 12 | 0.5-0.8 |
| forgets through Flink's state TTL; saves wait | 144-348 | 191-1044 | 12 | 2.3-4.4 |
| state TTL; saves do not wait (unaligned) | 132-242 | 183-337 | 1 | 2.3-4.0 |
| forgets through a daily timer; saves do not wait | 128-173 | 155-268 | 3 | 0.6-0.7 |

The state's size was not the cause (11 MB in all four). Saves waited until all three
copies of the job reached them, and a busy copy delays that; unaligned saves do not
wait. Flink's state TTL cost 2-3 ms a transfer; a timer per sender, moved at most
once a day, costs nothing measurable. The job runs the last version: 99 of 100
decisions under 300 ms at 150 and at 200 transfers a second in all three repeats.
The first table was taken with the first version; the two changes matter only under
load.

## Notes

- On the main dataset every fraud's payee counts as confirmed a day after the fraud.
  A real bank learns fewer (78% in the month test), so the memory helps less there.
- The second look raises recall and lowers precision.
- The analyst of the month test never errs and always answers within a day; a real
  one is slower and sometimes wrong.
- The job forgets a sender silent for 90 days, longer than any window a feature
  reads. It saves all its state every 2 seconds; for a bank's millions of customers
  it would have to save only what changed.
- Everything runs on one laptop, so speed depends on power and on other programs.
- ClickHouse stopped for 30 seconds in a live test, 16 October: all 7,513 decisions
  were stored, all 57 holds have a case, and the audit chain stayed whole.

## The data behind these figures

- `raw/fresh_seeds.json`: the 20 fresh datasets, each run.
- `raw/day_features_seeds.json`: the 24 and the 28 features on 20 earlier datasets.
- `raw/models_compare.json`: the eight models, on all the rows and on the small sample.
- `raw/money_held.json`: the money held on the main dataset's last six days.
- `raw/retrain_fresh.json`: retraining when fraud changes, each run.
- `raw/ibm_memory.json`: the memory on IBM AML, each run.
- `raw/ibm_as_published.json`: IBM AML scored as its paper does, each run.
- `raw/speed_repeats.json`: every speed repeat and the four versions of the job.
- `raw/sources_and_test_transfer.json`: each data source left out, and the test
  transfer, on each dataset.
- `raw/amounts_cbu.json`: our amounts and the Central Bank-sized ones, on each
  dataset.
- The month test was deleted from ClickHouse and Redis after it was read; its
  figures are kept only here.
