# Related work

What each source is, and what we take from it.

## "P2P" means three different things

P2P **payments** between people (this project), P2P **lending** (online loans
between people) and P2P **networking** (computer networks). Several of the first
papers we found turned out to be about lending or networks, so searches have to
say "payments".

## How fraud detection should be measured

- **Machado et al. (2026)**, *Anatomy of peer-to-peer (P2P) lending fraud: A review
  with managerial implications*, International Journal of Information Management
  Data Insights 6, 100425. A review of 53 studies of lending fraud. Most of them
  report only accuracy. We use its list of data problems (few labels, very few
  frauds, fraud that changes, links between accounts, explanations) as a checklist.
  It is about lending, not payments.
- **Afriyie et al. (2023)**, *A supervised machine learning algorithm for detecting
  and predicting fraud in credit card transactions*, Decision Analytics Journal 6,
  100163. Reports 96% accuracy. From their own tables, precision is 9.2% and F1
  16.7%: about 11 alerts for every fraud caught. A model that never says "fraud"
  would score 99.6% accuracy on their test set. This is why we report recall,
  precision, F1 and PR-AUC, not accuracy.
- **Wang (2018)**, *Detection of fraudulent users in P2P financial market*, MATEC
  Web of Conferences 189, 06004. Reports only AUC 0.780 on a lending platform with
  over 10% fraud. Used as a contrast.

## Links between accounts matter

- **Hemel, Hallaji & Razavi-Far (2026)**, *TSAI-MetaFraud: A Benchmark Dataset for
  Financial Fraud Transaction and Behavioral Risk Detection in Metaverse Ecosystems*,
  arXiv:2607.09528. On financial fraud a table model (XGBoost) scores 0.00; only a
  graph model finds it. The same idea as our mule finding: a view of one transfer
  at a time cannot see a pattern made of several transfers.
- **Wang, Liu, He & Du (2020)**, *A Graph Attentive Network Model for P2P Lending
  Fraud Detection*, KSEM 2020. On real lending data, links between accounts beat
  personal attributes, and each decision is explained. But their label is late
  payment, not fraud.

## Public data and how to read scores on it

- **PaySim**, and the open repository `ris3abh/aml-p2p-fraud-detection` (MIT
  licence). It reports PR-AUC 0.380 on PaySim's last 7 days (1.142% fraud), and 49.4%
  of the fraud at a 2% alert budget, which we compare with (`results.md`). PaySim's
  balance columns give the answer away: with them a model scores close to 1. So a
  very high score on public data can mean a broken model.
- **Altman et al. (2023)**, *Realistic Synthetic Financial Transactions for
  Anti-Money Laundering Models*, NeurIPS, arXiv:2306.16424v3. The IBM AML datasets
  and how to score them: 60/20/20 by time, F1 on laundering. In its Table 2, on
  HI-Small, graph neural networks reach F1 28.7-56.8. Blanuša et al. (2024,
  arXiv:2402.08593, Table 4) add boosted trees: 19.8-21.3 on the file's own columns,
  60.5-64.8 with GFP (circles, chains and fan shapes around each transfer, over the
  whole graph). We compare with these tables (`results.md`).
- **Tritscher et al. (2022)**, *Open ERP System Data For Occupational Fraud
  Detection*, arXiv:2206.04460. They also generate fraud data because real data is
  not available. They ask that a generator publish its code and parameters, which
  ours does, and warn that fraud added on top of normal data is too easy to find.
  Ours adds fraud this way too, which is part of why our scores are so high.

## Sources from Uzbekistan

- **Cybersecurity Centre of Uzbekistan, annual report 2025** (csec.uz):
  - 40 mobile apps checked, against 18 in 2024;
  - 54 of 157 serious app flaws were about protecting data in transit;
  - 21 million leaked database rows and 1,697 login and password pairs found on the
    darknet;
  - banking and finance has the second largest share of flaws (22.84%).

  Only 3 of its 247 incidents were phishing, but it records attacks on state
  websites, not fraud against customers.
- **Central Bank of Uzbekistan, *Review of International Migration and Individuals'
  Foreign Exchange Operations*** (March 2026;
  https://cbu.uz/en/press_center/releases/3611322/). $18.9 billion received from
  abroad in 2025; $8.6 billion of it (46%) as P2P transfers to cards, 1.4 times more
  than a year before.
- **Central Bank card figures as of 1 April 2026**
  (https://cbu.uz/en/statistics/paysistem/3744584/). The generator chooses banks by
  their cards in circulation.
- **Central Bank requirements for P2P transfers, from 16 November 2026** (the
  fraud-prevention regulation, reg. 3759, in its edition from that date;
  https://lex.uz/ru/docs/8011963):
  - no transfers through websites;
  - a new device switches the linked cards off;
  - each bank sets its own limit for transfers without extra confirmation, and is
    responsible for fraud on such transfers (UZA's report of the change; the text of
    that edition was not read);
  - payee names are masked.
- **Anti-money-laundering rules for banks** (reg. 2886 of 23 May 2017, changed by
  No. 343-В-12 of 3 March 2023; https://lex.uz/acts/3212192). Item 49 counts
  suspicious card transfers over up to 30 days (`threats.md`). This led to our
  day-and-week counterparty features.
- **The same regulation, reg. 3759** (21 January 2026, in force from 22 April 2026).
  The bank app must block use during calls. It sets no sums: our 10,000,000 UZS
  structuring threshold is a round figure we chose.
- **kun.uz, 13 May 2026**
  (https://kun.uz/ru/news/2026/05/13/v-uzbekistane-nachali-p2p-monitoring-poka-mnogo-neyasnostey).
  From April 2026 the Tax Committee watches people's P2P activity. Our structuring
  rule would also catch undeclared trading income. This system is meant to protect
  account holders; tax checks would confuse any test on real Uzbek data.

- **Usarov & Zaxidov (2026)**, *FinTech to'lov platformalarida firibgarlikni aniqlash va
  tranzaksiya xavfsizligi*, Moliya va Bank ishi Jurnali, special issue, 189-194. A
  review in Uzbek: machine learning beats rules. It gives no measured result of its
  own.
- **Juraeva (2025)**, *Prospects for the Introduction of Artificial Intelligence
  Technologies in the Banking System of Uzbekistan*, Journal of International Finance
  and Accounting, 2025(2). Names fraud detection as one use of AI in banks; no
  measured result for Uzbek banks.

## Patents

Close to this work, found on Google Patents on 31 October 2026. Summaries only; the
full claims were not read.

- **Zoldi & Mayer, US 11,037,229 (Fair Isaac).** Scores UK Faster Payments with
  profiles of the payer and the payee; payments settle in under 15 seconds.
- **Novick & Turgeman, US 11,580,553 (BioCatch).** Finds mule accounts by how the user
  behaves inside the account, so the mule must be the bank's own client.
- **Burke et al., US 12,505,445 (Early Warning Services).** Scores a payment before the
  money moves and warns the user, who can cancel or confirm.
- **Hendry et al., US 11,315,119 (USAA).** Sends transaction events through a stream,
  adds data to them and checks them for fraud as they arrive.

A wider search on 2 November 2026 (Google Patents, nine queries, class G06Q 20/4016,
priority from 2016; about 1,150 hits, 18 read by abstract) added 14 more, among them:
BioCatch WO 2026/105115 (one score from the sending and the receiving bank, the idea
of a national payee check), Actimize US 2025/0315834 (mules by link prediction), Bank of
America US 2022/0358505 (a list of known malicious accounts, abandoned) and Sberbank
RU 2699577 / EA 038265 (a graph search for fraudulent transactions). Uzbekistan's own
patent database (im.adliya.uz) opens only after a OneID login. Searched there on 2 November
2026 with "firibgar" and "мошенн": one invention application on protecting card
payments from theft (20240644, filed 2024, G06Q 20/34 and 20/40, waiting for
examination), no utility models, and three registered programs on transaction fraud
(2025-2026); titles only, the descriptions did not open.

## Model families

- **TabPFN** (Prior Labs, checkpoint 3.5). A ready-trained model for tables. It
  answers in about 0.3 seconds, our model in 0.4 ms, so we use it only as the second
  look, on the transfers just under the cut-off (`results.md`).
- **arXiv:2407.00956**, *A Closer Look at Deep Learning Methods on Tabular
  Datasets*. Tree models stay very strong on tables. This agrees with our
  comparison: the tree models were ahead of SVM and logistic regression
  (`results.md`).
- **arXiv:2410.17758**, *A Neural Network Alternative to Tree-based Models*. Built
  for gene data with thousands of columns; our data has 28. Read, not tried.
- **ACM Computing Surveys (2026)**, *A Survey on Tabular Data: From Tree-based
  Methods to Tabular Deep Learning*, doi 10.1145/3807777. Background only.

## Sources that changed the system

| Source | What changed |
|---|---|
| PaySim | rule limits now follow the data that is available |
| AML rules, reg. 2886, item 49 | counting a card's counterparties over a day and a week |
| fraud-prevention regulation, reg. 3759 | we expect the call signal to disappear (`threats.md`) |
| Cybersecurity Centre report | we measured the cost of encryption and mutual TLS |
| Tritscher et al. | the generator's rules and code are published |
| TabPFN | the second look |

The other papers changed only how we report results.

## Datasets we looked at and did not use

- **Kaggle credit card set (ULB)**: the columns are anonymised, so no reason can be
  given for a decision. Its 0.17% fraud rate is the real card rate our data is held
  against.
- **IBM Synthetic Data Sets**: P2P payments with labels, but a paid product.
- **Kaggle UPI sets**: themselves generated, with no description of how.
- **BankSim, Sparkov**: people paying shops, not people.
- **AMLSim**: tried and removed; its daily clock cannot see a collection stage.

## What no source gives us

- real Uzbek P2P transfer data;
- a system we could compare with directly;
- public P2P evidence for the payee side. The closest is IBM AML, transfers between
  bank accounts, where fan-in is the best-caught scheme.
