# Results

The latest measurement of each part of the system. All data comes from our
generator (`data.md`), so these are design targets, not results from a real bank.
Older measurements are in git (`README.md`).

## Quality on the main dataset

The last six days of the main dataset: 100,000 transfers, 233 of them fraud, which
the model never saw while learning.

| | recall | precision | F1 | alerts | fraud caught |
|---|---|---|---|---|---|
| model | 56.7% | 78.1% | 65.7% | 169 | 132 |
| model + second look | 66.5% | 70.1% | 68.3% | 221 | 155 |

The second look holds 52 more transfers, 23 of them fraud. Lowering the cut-off to
the same 52 alerts would catch 21. By type, the model catches structuring 62%,
account takeover 76%, mules 61% and APP 30%.

## Money held

The same six days in money, from the generated amounts: 2,179.2 billion UZS in all,
802.2 million of it in the 233 frauds. Only the victims' money counts: APP, account
takeover and mules, 186 frauds with 410.1 million UZS. Structuring (392.1 million in
47 transfers) is the client's own money split under the threshold, so holding it
saves no one's money; the system holds 75.6% of it. The rules alone are the job with
no model and its 11 rules (11 November).

| | alerts | victims' money held, million UZS | share of victims' money | honest transfers held |
|---|---|---|---|---|
| rules alone | 10,680 | 97.6 | 23.8% | 10,641 |
| model | 169 | 193.3 | 47.1% | 37 |
| model + second look | 221 | 246.0 | 60.0% | 66 |

By type, with the second look: account takeover 82.1%, mules 62.4%, APP 37.2%. Only
39 of the rules' 10,680 alerts are fraud: with amounts as large as real ones, the
amount rules fire on many honest transfers. An analyst's hour costs about 94,000 UZS
(16.6 million UZS a month in finance and insurance in 2025, Statistics Agency,
siat.stat.uz/data/464; 176 hours). One alert of the system holds 1.11 million UZS of
the victims' money, so the alerts pay for themselves unless a case takes more than
11 hours; one alert of the rules alone holds about 9,000 UZS, about 6 minutes.

## Quality on 20 fresh datasets

One test of 233 frauds moves by a case or two either way, so on 11 November we
repeated it on 20 datasets with new seeds (201-220, 3,642 test frauds), never used
while building the system; the second look again on 9 December, with its new
examples. Averages with 95% intervals:

| | recall | precision | F1 | alerts | fraud caught |
|---|---|---|---|---|---|
| model | 59.9% ± 2.3 | 74.4% ± 3.5 | 66.0% ± 1.4 | 2,963 | 2,179 |
| cut-off lowered to as many alerts | 65.4% ± 2.1 | 65.5% ± 3.3 | 65.1% ± 1.5 | 3,681 | 2,381 |
| model + second look | 67.3% ± 1.8 | 67.6% ± 3.6 | 67.1% ± 1.6 | 3,681 | 2,452 |

The second look beats a lowered cut-off on all 20 datasets: F1 +2.0 [+1.4, +2.6].
Against the model alone it gives seven points of recall for seven of precision.
Until 9 December TabPFN's honest examples were drawn at random, and nearly all were
plainly honest. With honest transfers the model ranks just under its alert level,
F1 rose from 66.3% to 67.1% (higher on 14 datasets, lower on 6), 54 fewer honest
transfers were held, and the victims' money held stayed the same (57.8%).

The four day-level features (money into the payee, payers new to it, the sender's
first-time payees and the money sent to them) were added on 13 October. On 20
earlier datasets they raised the model's F1 on 16 of them, by 1.3 points [0.2, 2.4].

## Other models

Eight kinds of model on the same rows of the main dataset, 11 November: the 28
features, 320,000 rows to learn, 80,000 for the cut-off, 100,000 to test, each
model's cut-off where its F1 is highest. Time is a batch in Python on the laptop,
not the live job.

| model | PR-AUC | recall | precision | F1 | ms for 1,000 transfers |
|---|---|---|---|---|---|
| LightGBM, five models (served) | 0.671 | 56.7% | 78.1% | 65.7% | 35.5 |
| XGBoost | 0.670 | 66.1% | 72.0% | 68.9% | 1.1 |
| sklearn boosting | 0.666 | 62.7% | 70.9% | 66.5% | 18.6 |
| random forest | 0.625 | 55.4% | 71.3% | 62.3% | 4.0 |
| logistic regression | 0.517 | 43.8% | 75.6% | 55.4% | 0.7 |
| RBF SVM, 40,516 rows to learn | 0.403 | 39.5% | 58.2% | 47.1% | 147.0 |
| linear SVM | 0.477 | 42.1% | 67.6% | 51.9% | 0.5 |

The tree models are close and far ahead of the rest, and LightGBM and XGBoost rank
the transfers equally well (PR-AUC 0.671 and 0.670), so the model stays. XGBoost's
higher F1 comes from its cut-off: 214 alerts against 169. sklearn boosting has the
served model's settings; without the L2 penalty it falls to PR-AUC 0.33-0.46.

TabPFN learns from at most 5,000 rows on a CPU and would need about 5.5 hours to
score these rows at the speed in the table below (a first probe of 1,000 rows,
start-up included, said 9), so it is compared on a small sample: 5,000 rows to
learn, 3,233 to test, with all the fraud (7.2% fraud, so compare the models with
each other only):

| model | PR-AUC | recall | precision | ms for 1,000 transfers |
|---|---|---|---|---|
| TabPFN | 0.942 | 81.1% | 92.6% | 110,605 |
| LightGBM, five models (served) | 0.936 | 87.6% | 88.3% | 55.4 |
| sklearn boosting | 0.931 | 80.7% | 91.3% | 65.7 |
| random forest | 0.934 | 81.1% | 91.7% | 27.9 |
| XGBoost | 0.933 | 86.3% | 88.9% | 1.4 |
| RBF SVM | 0.860 | 77.3% | 80.0% | 75.5 |
| logistic regression | 0.846 | 67.4% | 85.3% | 0.6 |
| linear SVM | 0.791 | 61.8% | 82.3% | 0.9 |

TabPFN has the strongest score and is far too slow for every transfer, which is why
it is the second look and not the main model.

## What each data source adds

Five fresh datasets (seeds 301-305), 11 November. The system's recipe each time, with
one data source's features left out, or with a signal the model does not use added.
The payee's row was measured again on 12 December on the payee's 8 features alone:
the three groups also hold 6 features of the sender.
Averages:

| | PR-AUC | F1 | PR-AUC against all 28 |
|---|---|---|---|
| all 28 features | 0.665 | 64.6% | - |
| without the payee's fan-in over the hour | 0.655 | 63.1% | -0.010 |
| without counterparties over a day and a week | 0.590 | 58.2% | -0.075 |
| without the memory of confirmed accounts | 0.615 | 60.3% | -0.050 |
| without the payee's 8 features | 0.502 | 50.1% | -0.163 |
| without the app's session signals | 0.649 | 64.4% | -0.016 |
| without the region | 0.663 | 64.2% | -0.002 |
| with a family link added | 0.671 | 64.5% | +0.006 |
| with a device new to the sender added | 0.666 | 63.9% | +0.001 |

The payee's fan-in lowered PR-AUC on four of the five datasets, each of the next
four on all five. The payee's 8 features are its fan-in over the hour (2), its payers
over a day and a week and its money and new payers over a day (4), and whether it or
its contacts are confirmed fraud accounts (2). Without the sender's 6 features of the
same groups, F1 is 63.0%: -1.7 [-6.1, +2.8], lower on three of the five datasets. The region and a new device change nothing. A family link changes
nothing either (F1 -0.1 [-3.8, +3.6]), and a sending bank rarely knows who is
family. The region still serves one rule: IMPOSSIBLE_TRAVEL held 13 of 47,804
legitimate moves between regions, and 8 of the 13 came beside a takeover the label
calls normal (a tenth of fraud is never reported).

## Real statistics in the generator

On 10-11 November the generator moved from our own figures to official ones
(`data.md`): each person's usual amount from the Central Bank's eight bands for P2P
transfers in 2025 (46.1% under 1 million UZS; Central Bank of Uzbekistan, Telegram,
20 February 2026, t.me/centralbankuzbekistan/12821), the regions by population on 1
January 2026, households of 1 to 8, and 22% of people travelling in a month
(Statistics Agency). Every figure in this file was measured again on it.

The amounts changed the results most. On 10 November, before the rest changed, the
system's recipe ran on our old amounts (about 133,000 UZS in the middle) and on the
Central Bank's (about 1.6 million), with the same people, transfers and fraud:

| | F1, our amounts | F1, real-sized | PR-AUC, our amounts | PR-AUC, real-sized |
|---|---|---|---|---|
| main dataset | 72.4% | 67.8% | 0.733 | 0.669 |
| seeds 301-305, average | 71.7% | 67.4% | 0.748 | 0.687 |

F1 fell on all five datasets, by 4.3 points on average [-8.8, +0.1]; PR-AUC fell by
0.061 [-0.092, -0.030]. Structuring suffered most (84.3% caught, then 64.5%), because
many honest transfers now also sit just under 10 million. So our old amounts made the
figures a few points better than real-sized ones; the payee's information (about 15 points, above)
matters far more.

The fraud amounts and the mix of schemes stay our own. The police's figures for 2024
agree on the size: 58,800 cybercrimes cost 603 billion UZS, about 10.3 million a
crime, against 10.4 million a victim of our account takeover. Their mix differs:
about three quarters of their cases took over a card or a phone (a harmful link, or
an SMS code coaxed out of the victim), against a fifth of our frauds. The mix is a
design choice; the police's is a comparison only.

## A test transfer first

An APP fraudster can have the victim send 10,000 UZS to the payee first; the payee
is then no longer new. On the main dataset the served model then holds 0 of the 73
APP frauds instead of 22. On the five fresh datasets, each with its own model, it
holds 142 of 313 (45%) without the test transfer, 3 (1%) with one 10 minutes before,
4 (1%) with one a day before.

## A month through the running system

On 10 December a new month went through the running system, with the second look
as rebuilt on 9 December: 500,000 transfers, 919 of them fraud, from people and
cards the system had never seen, at 100 a second. A script played the analyst: a
day after each hold it gave the true verdict. Half of the clients reported a missed
fraud a week later.

| days | frauds caught | holds | holds that were fraud |
|---|---|---|---|
| 1-10 | 216 of 334 (65%) | 363 | 60% |
| 11-20 | 153 of 263 (58%) | 223 | 69% |
| 21-31 | 202 of 322 (63%) | 272 | 74% |
| the month | 571 of 919 (62%) | 858 | 67% |

At first every sender and payee is new. As their history and the memory of
confirmed fraud accounts grow, false holds fall from 147 in the first ten days to 70
in the last eleven. The bank learned of 676 of the 919 frauds (74%): the analyst
confirmed 553, clients reported 123.

A model retrained on these labels was a little better than the served one: on the
77,007 decisions a week old or more it caught 85 of the 168 frauds against 80 at
the same 99 alerts (F1 63.2% against 59.9% on the true answers), and on the main
dataset's last six days 135 of 233 against 132, with 166 alerts against 169. But its
F1 was higher in only 92.5% of 1,000 redraws of the compared decisions, under the
95% the retrainer needs, so the served model stays: a month of fraud types the model
already knows adds little. The week was read on the transfers' own time, since the
month streamed in 95 minutes; the retrainer reads it on the clock the decisions were
made. The October run of this test showed two faults in the retrainer, both fixed:
it compared the models on decisions too new for clients' reports, which favours the
served model; and it learned from the rows where the served model's cut-off was set,
which broke the second look's band after a switch.

## Retraining when fraud changes

Six fresh datasets (seeds 201-206). In each, the bank's history (the first 40%) has
no examples of one fraud scheme. On the next 40% the bank learns of a fraud only
when an analyst confirms a hold (a day later) or a client reports a missed one (half
of them, a week later). On the last 20% the old and the retrained model are compared
at the same number of alerts. Averages, 11 November:

| new scheme | known to the bank | PR-AUC, old | retrained | all known | its frauds caught: old -> retrained (all known) |
|---|---|---|---|---|---|
| none | 53% | 0.596 | 0.664 | 0.667 | - |
| mules | 43% | 0.518 | 0.595 | 0.609 | 13 -> 26 of 264 (35) |
| APP | 46% | 0.540 | 0.628 | 0.648 | 36 -> 58 of 375 (76) |
| account takeover | 46% | 0.480 | 0.572 | 0.604 | 57 -> 74 of 272 (89) |
| structuring | 44% | 0.501 | 0.612 | 0.639 | 15 -> 54 of 211 (78) |

The retrained model was better in all 30 runs. It caught 212 frauds of a new scheme
against 121, 1.8 times as many; 278 if every fraud were known. The gap is the labels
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
| our data (the last six days) | 2,000 | 93.1% (217 of 233) | 10.9% |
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

From a transfer's arrival to the decision, in milliseconds, on mains power, 12
November. The target is 300 ms. Three repeats at each rate, each from a fresh job:

| transfers a second | mean | p99 |
|---|---|---|
| 10 | 26-37 | 30-49 |
| 50 | 46-56 | 79-94 |
| 100 | 58-65 | 114-128 |
| 150 | 105-108 | 324-339 |
| 200 | 229-311 | 662-1,125 |

The target holds up to 100 transfers a second. At 10 a second the job's own work is
3.6 ms a transfer and the model 0.4 ms of it; the rest is the wait between Kafka and
Python, which grows with the rate. On 15 October the same laptop held the target up
to 200 a second (p99 86-90 ms at 100, 143-255 at 200). The job as it was before the
30-day limit, run on 12 November on the next rows of the same data, was no faster
(p99 238 ms at 100, 326 at 150, 2,664 at 200). So the limit costs nothing measurable,
and the difference lies in the laptop's state: its power mode was Balanced, and
October's was not recorded.

On 15 October one repeat at 150 a second reached 425 ms: for 4 seconds two saves of
the job's state took 200 and 370 ms instead of about 20. To find the cause we ran
the job in four versions, three repeats each:

| version of the job | p99, 150 a second | p99, 200 a second | saves over 150 ms | rules and memory, ms |
|---|---|---|---|---|
| keeps every sender; saves wait for all three copies | 107-147 | 157-654 | 12 | 0.5-0.8 |
| forgets through Flink's state TTL; saves wait | 144-348 | 191-1044 | 12 | 2.3-4.4 |
| state TTL; saves do not wait (unaligned) | 132-242 | 183-337 | 1 | 2.3-4.0 |
| forgets through a daily timer; saves do not wait | 128-173 | 155-268 | 3 | 0.6-0.7 |

The state's size was not the cause (11 MB in all four). Saves waited until all three
copies of the job reached them, and a busy copy delays that; unaligned saves do not
wait. Flink's state TTL cost 2-3 ms a transfer; a timer per sender, moved at most
once a day, costs nothing measurable. The job runs the last version.

## Notes

- On the main dataset every fraud's payee counts as confirmed a day after the fraud.
  A real bank learns fewer (71% in the month test), so the memory helps less there.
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
- `raw/month_live.json`: the month through the running system, and the retraining on
  it.
- `raw/ibm_memory.json`: the memory on IBM AML, each run.
- `raw/ibm_as_published.json`: IBM AML scored as its paper does, each run.
- `raw/speed_repeats.json`: every speed repeat of 12 November and 15 October, the job
  before the 30-day limit, and the four versions of the job.
- `raw/sources_and_test_transfer.json`: each data source left out, and the test
  transfer, on each dataset.
- `raw/amounts_cbu.json`: our old amounts and the Central Bank-sized ones, on each
  dataset.
