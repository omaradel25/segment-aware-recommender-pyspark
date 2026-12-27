# Segment-Aware E-Commerce Recommendation and Purchase Propensity Modeling at Scale Using Apache Spark

**Authors:** `[Author 1]` and `[Author 2]` (`[Author 3]`)
**Affiliation:** Computer Engineering Department, Faculty of Engineering, Cairo University, Egypt

> **How to use this skeleton.** The section order follows the course *Paper Template* (Abstract, 1 Introduction, 2 Related Work, 3 Proposed Approach, 4 Results, 5 Conclusions, References). Every `[placeholder]` is filled from a file in the notebook's results folder (file name given in brackets after each table or figure). Formatting required by the template: Times New Roman 13 pt, 1.0 spacing for the abstract and 1.5 spacing for the rest, at least 6 pages without references, references as a numbered APA list. Plagiarism must stay below 15%, so write the prose in your own words.

---

## Abstract

E-commerce recommender systems are routinely evaluated with aggregate ranking metrics, which can hide large differences between high-value repeat customers and casual browsers. We present a leakage-free, end-to-end PySpark pipeline on the REES46 multi-category store dataset (`[N_months]` months, `[N_raw_events]` raw events, a `[USER_SAMPLE_PCT]%` user sample of `[N_events]` events from `[N_users]` users) that combines behavioral customer segmentation, next-period purchase prediction, implicit-feedback collaborative filtering, and market-basket mining. With a strict chronological split we separate users without purchases ("Browsers") and compare K-Means with Bisecting K-Means (`[Best_K]` clusters, silhouette `[Best_Sil]`) and with rule-based RFM quintiles. Tree-based classifiers predict next-period buyers (`[Best_Clf]`, PR-AUC `[Best_PRAUC]` against a baseline of `[Base_PRAUC]`), and Alternating Least Squares (ALS), global and per segment, is compared with global and segment popularity. Per-segment results show that `[Key Finding 1: e.g. ALS gives its largest NDCG@10 lift in segment X, while segment Y is served as well by popularity]`, and that `[Key Finding 2: e.g. when already-seen products are removed, popularity outperforms ALS]`. FP-Growth yields `[N_rules]` high-lift cross-sell rules, and a scalability study from 25% to 100% of the sample shows `[scaling result]`.

**KEYWORDS:** customer segmentation, recommender systems, alternating least squares, purchase propensity, market-basket analysis, Apache Spark

---

## 1. Introduction

Online multi-category retailers record large volumes of implicit feedback: product views, cart additions, and purchases. Collaborative filtering and association rules are widely used to personalize product discovery, yet offline evaluations usually report a single score for all users. In practice a small group of loyal buyers produces a large share of revenue, while most visitors only browse. Averaging over both groups hides where personalization helps and where it fails.

We build a reproducible distributed pipeline in Apache Spark and answer seven business questions:

* **BQ1 (Funnel):** Where does the view → cart → purchase funnel lose customers, and when are the peaks?
* **BQ2 (Segmentation):** Which customer segments exist, and which generate most revenue?
* **BQ3 (Propensity):** Who is most likely to purchase in the next period, and which signals predict it?
* **BQ4 (Recommendation):** Do personalized ALS recommendations beat popularity baselines, and for which segments?
* **BQ5 (Cross-sell):** Which products are bought together, and how much revenue would recommendations capture per segment (offline)?
* **BQ6 (Sensitivity):** How sensitive are the results to event weights and to repeat-versus-discovery recommendation?
* **BQ7 (Scalability):** How does the pipeline scale with data volume?

**Contributions.**
1. A leakage-free pipeline: features, segments, ALS factors, and association rules use only events before a split time; labels and truth come from after it.
2. A hybrid segmentation: zero-purchase users form a separate "Browsers" segment; buyers are clustered with K-Means and Bisecting K-Means and compared with RFM quintiles.
3. Per-segment evaluation: Hit Rate@K, NDCG@K, catalog coverage, and offline revenue captured are reported for every segment, not only overall.
4. An explicit analysis of what an offline evaluation can reach (share of test buyers unseen before the split, share of test purchases of known items).
5. Ablations (event weights, repeat versus discovery) and a scalability benchmark (`[+ cluster experiment if done]`).

---

## 2. Related Work

### 2.1 Customer Segmentation and RFM Analytics
`[2–3 paragraphs: RFM as the classical customer-value model; clustering of RFM and clickstream features with K-Means and hierarchical variants; use of silhouette and elbow for choosing k. Cite 3–4 papers.]`

### 2.2 Purchase Prediction and Implicit-Feedback Recommendation
`[2–3 paragraphs: purchase-intent prediction from session logs as an imbalanced classification task; implicit-feedback ALS (Hu, Koren & Volinsky, 2008); popularity baselines; frequent-pattern mining with FP-Growth (Han et al., 2000). Cite 3–4 papers.]`

### 2.3 Offline Evaluation of Recommenders
`[1–2 paragraphs: popularity bias in offline evaluation, per-group evaluation, ranking metrics. Cite 2–3 papers.]`

### 2.4 Positioning of This Work
`[1 paragraph: what is different here — segment-level evaluation, leakage-free split, multi-month Spark pipeline, scalability.]`

---

## 3. Proposed Approach

### 3.1 Dataset and Preprocessing
We use the public REES46 multi-category store dataset (`[months used]`), whose rows are user events with the fields `event_time`, `event_type`, `product_id`, `category_id`, `category_code`, `brand`, `price`, `user_id`, and `user_session`. The raw files contain `[N_raw_events]` events (`[Raw_GB]` GB compressed; *[ingestion_log.csv]*).

Preprocessing in PySpark:
1. Each monthly file is streamed once with an explicit schema; timestamps are parsed from UTC strings.
2. A deterministic **user-level** sample (`hash(user_id) mod 100 < [USER_SAMPLE_PCT]`) keeps complete histories for the sampled users in every month. Row-level sampling would break recency, session, and split computations. The sampled data are stored as typed parquet (`[Sample_MB]` MB).
3. Rows with null identifiers or timestamps, non-positive prices, unknown event types, and exact duplicates are removed (`[pct_removed]%` of rows; *[data_quality.csv]*). Missing `category_code` (`[pct_null_cat]%`) and `brand` (`[pct_null_brand]%`) are kept because they are legitimate in this catalog.
4. The data contain no quantity field, so each purchase event is one unit sold at `price`. `[State whether remove_from_cart events occur in the months used; in the October file they do not, so cart abandonment is measured through session-level funnels rather than remove events.]`

### 3.2 Chronological Split
Events are split at a time `T` (`[Cutoff_Date]`): `[80]%` of the time span is the train period, whose last `[20]%` is a validation slice used only for tuning, and the remaining period is the test period (`[Test_Start]` to `[Test_End]`). `[Mention seasonality: if Nov–Dec are used, the validation slice and the test period may contain Black Friday and pre-Christmas shopping; state the exact dates and discuss the effect.]`

> **[Figure 1: pipeline architecture]** *Data loading per month → user sample → clean → split at T → features/segments/ALS/FP-Growth on the train period → evaluation on the test period.*

### 3.3 Features and Customer Segmentation (BQ2)
For each user seen before `T` we compute Recency, Frequency (distinct purchase sessions), and Monetary value; counts of views, carts, and purchases; sessions, active days, distinct categories and brands; tenure and days since the last event; funnel ratios; and price-affinity features. Users with no purchase before `T` form the **Browsers** segment. For buyers, skewed features are transformed with `log(1+x)` and scaled with `StandardScaler` (no centering, so Bisecting K-Means can split the root cluster). We compare K-Means and Bisecting K-Means for `k = 3…8` with the silhouette score and the within-cluster cost, and compare the chosen clustering with rule-based RFM quintiles (cross-tabulation). Segment names are heuristic labels derived from medians of recency, frequency, and monetary value.

### 3.4 Purchase Propensity Classification (BQ3)
The label is 1 if the user makes at least one purchase after `T`. Decision Tree, Random Forest, and GBT classifiers are placed in a Spark ML `Pipeline` and tuned with `CrossValidator` on **PR-AUC**, because buyers are a small minority (`[Pos_Rate]%`). The minority class is weighted by the square root of the class ratio. Constant features are dropped automatically. We report PR-AUC, ROC-AUC, precision, recall, and F1 of the buyer class, and the lift in the top 10% of scores, against a majority-class baseline. Accuracy is reported for completeness but is not informative here.

### 3.5 Implicit ALS, Popularity Baselines, and FP-Growth (BQ4–BQ6)
* **Interaction scores.** Train-period events are weighted (`view = 1`, `cart = 3`, `purchase = 5`), summed per (user, item), and transformed with `log(1+sum)`.
* **Models.** Global popularity; segment popularity; global ALS (`implicitPrefs = True`, `rank`, `regParam`, `alpha` tuned on the validation slice over `[grid size]` settings with `[ALS_TUNE_ITERS]` iterations, final models with `[ALS_ITERS]`); and one ALS model per segment (segments below `[MIN_SEG_USERS]` users, or holding more than `[MAX_SEG_SHARE]` of all interaction pairs, use the global model because they would be near-copies of it).
* **Settings.** *Repeat allowed* (a reminder-style setting) and *discovery only* (already-seen products removed).
* **Ablations (validation window).** Four event-weight schemes crossed with the two settings, each with `[ALS_TUNE_ITERS]` ALS iterations.
* **FP-Growth.** Baskets are the distinct products purchased in one session before `T` (2 to `[MAX_BASKET]` items); rules are filtered to `lift > 1`.

### 3.6 Evaluation Protocol (BQ4–BQ5)
For each test-period buyer `u` seen before `T`, with truth set `G_u` and top-`K` list `R_u` (`K = 10`):

HR@K(u) = 1 if |R_u ∩ G_u| > 0; Precision@K = |R_u ∩ G_u| / K; Recall@K = |R_u ∩ G_u| / |G_u|; NDCG@K = DCG@K / IDCG@K with DCG@K = Σ_j 1[i_j ∈ G_u] / log2(j+1); Coverage@K = |∪_u R_u| / |catalog|.

Offline revenue captured for segment `s` is the sum, over its evaluated users and the hits in their top-`K` lists, of each item's average **pre-split** price. It is a descriptive upper bound, not a causal estimate. At most `[MAX_EVAL_USERS]` users are sampled for evaluation. Because users first seen after `T` and items first purchased after `T` cannot be recommended offline, we report their shares (*[evaluation_coverage.csv]*).

### 3.7 Implementation and Environment
The pipeline is a single PySpark notebook (Spark `[version]`, `[master / cluster]`, `[cores]` cores, `[driver memory]` driver memory; *[run_info.json]*). Months are downloaded one at a time, sampled, stored as parquet, and the raw file is deleted, so the disk requirement is independent of the number of months.

---

## 4. Results

### 4.1 Dataset Summary and Funnel (BQ1)

| Month | Raw events | Sampled events | Users | Purchases | Revenue |
|---|---:|---:|---:|---:|---:|
| `[month]` | `[raw]` | `[sampled]` | `[users]` | `[purch]` | `[rev]` |

*Table 1: Data volume per month (*[ingestion_log.csv, monthly_summary.csv]*).*

| Funnel stage | Events | Users | Share of events |
|---|---:|---:|---:|
| view | `[N_view]` | `[U_view]` | `[%]` |
| cart | `[N_cart]` | `[U_cart]` | `[%]` |
| purchase | `[N_purch]` | `[U_purch]` | `[%]` |

*Table 2: Event-level funnel (*[funnel_events.csv]*).*

Event ratios can mislead when purchases happen without a cart (`[N]` purchasing users versus `[N]` carting users in the October data). We therefore also report the session-level funnel: `[x]%` of sessions with a view add to cart, `[y]%` of sessions with a cart end in a purchase, and `[z]%` of purchase sessions contain no cart event (*[funnel_sessions.csv]*).

> **[Figure 2: daily events and revenue, purchases by hour, top departments]** *[eda_daily.png, eda_hour_dept.png]*

`[1–2 paragraphs: main bottleneck (view→cart), "buy now" behavior, peak hours, top departments, monthly differences and promotional peaks.]`

### 4.2 Customer Segmentation (BQ2)

| k | K-Means silhouette | K-Means cost | Bisecting silhouette | Bisecting cost |
|---:|---:|---:|---:|---:|
| 3…8 | `[…]` | `[…]` | `[…]` | `[…]` |

*Table 3: Clustering model selection (*[segmentation_k_scores.csv]*).*

| Segment | Users | User share | Mean recency (days) | Mean frequency | Mean spend | Revenue share before T | Revenue share after T | Test conversion |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `[segment]` | `[N]` | `[%]` | `[R]` | `[F]` | `[M]` | `[%]` | `[%]` | `[%]` |
| Browsers | `[N]` | `[%]` | – | 0 | 0 | 0% | `[%]` | `[%]` |

*Table 4: Segment profiles and revenue concentration (*[segment_profile.csv]*).*

`[1–2 paragraphs: chosen algorithm and k, silhouette versus elbow trade-off, agreement with RFM quintiles (*rfm_vs_cluster_crosstab.csv*), revenue concentration, stability of revenue shares before and after T, share of Browsers who buy in the test period.]`

### 4.3 Purchase Propensity (BQ3)

| Model | PR-AUC | ROC-AUC | Buyer precision | Buyer recall | Buyer F1 | Top-decile lift | Accuracy |
|---|---:|---:|---:|---:|---:|---:|---:|
| Majority-class baseline | `[…]` | 0.5 | 0 | 0 | 0 | 1.0 | `[…]` |
| Decision Tree | `[…]` | `[…]` | `[…]` | `[…]` | `[…]` | `[…]` | `[…]` |
| Random Forest | `[…]` | `[…]` | `[…]` | `[…]` | `[…]` | `[…]` | `[…]` |
| GBT | `[…]` | `[…]` | `[…]` | `[…]` | `[…]` | `[…]` | `[…]` |

*Table 5: Next-period purchase prediction on held-out users (*[classification_results.csv]*).*

`[1 paragraph: best model, PR-AUC lift over the buyer rate, top features (*classification_feature_importance.csv*), why accuracy is uninformative, conversion differences across segments (Table 4).]`

### 4.4 Recommendation Quality (BQ4)

| Model (repeat allowed) | HR@10 | NDCG@10 | Precision@10 | Recall@10 | Coverage@10 |
|---|---:|---:|---:|---:|---:|
| Global popularity | `[…]` | `[…]` | `[…]` | `[…]` | `[…]` |
| Segment popularity | `[…]` | `[…]` | `[…]` | `[…]` | `[…]` |
| ALS | `[…]` | `[…]` | `[…]` | `[…]` | `[…]` |
| Segment-specific ALS | `[…]` | `[…]` | `[…]` | `[…]` | `[…]` |

*Table 6: Overall ranking quality on test buyers, repeat-allowed setting (*[model_comparison.csv]*). The discovery-only counterpart is in *[model_comparison_discovery.csv]*.*

| Segment | Eval users | Popularity HR / NDCG | Segment pop. HR / NDCG | ALS HR / NDCG | Segment ALS HR / NDCG | ALS lift vs. popularity |
|---|---:|---:|---:|---:|---:|---:|
| `[segment]` | `[N]` | `[…]` | `[…]` | `[…]` | `[…]` | `[%]` |

*Table 7: Per-segment results (*[hit_rate_by_segment.csv, ndcg_by_segment.csv]*).*

> **[Figure 3: hit rate by segment and model]** *[hit_rate_by_segment.png]*

Only `[share_reachable]%` of test purchases involve a user and an item both seen before `T`, and `[share_new_users]%` of test buyers are new users (*[evaluation_coverage.csv]*); this bounds every offline score.

`[2 paragraphs: where ALS helps most, where popularity is as good, Browsers behavior, effect of per-segment models, coverage differences, behavior in the discovery-only setting.]`

### 4.5 Iteration and Sensitivity (BQ6)

| Weights | NDCG (repeat) | HR (repeat) | NDCG (discovery) | HR (discovery) |
|---|---:|---:|---:|---:|
| Popularity | `[…]` | `[…]` | `[…]` | `[…]` |
| ALS default 1/3/5 | `[…]` | `[…]` | `[…]` | `[…]` |
| ALS balanced 1/2/3 | `[…]` | `[…]` | `[…]` | `[…]` |
| ALS purchase-heavy 1/4/10 | `[…]` | `[…]` | `[…]` | `[…]` |
| ALS purchase-only | `[…]` | `[…]` | `[…]` | `[…]` |

*Table 8: Validation-window ablation (*[iteration_experiments.csv]*). ALS hyper-parameter search is in *[als_tuning.csv]*.*

`[1 paragraph: effect of weights, repeat versus discovery, what each setting means for the business, the iterations made during the project (first run on one month and what was changed afterwards: wider ALS grid, class weights, additional recency features).]`

### 4.6 Cross-Sell Bundles and Offline Revenue (BQ5)

| If a customer buys | They also buy | Support | Confidence | Lift |
|---|---|---:|---:|---:|
| `[product (category)]` | `[product (category)]` | `[…]` | `[…]` | `[…]` |

*Table 9: Top FP-Growth rules by lift (*[top_bundles.csv]*).*

| Segment | Test revenue (evaluated) | Popularity | Segment pop. | ALS | Segment ALS | Share of ALS captured revenue |
|---|---:|---:|---:|---:|---:|---:|
| `[segment]` | `$[…]` | `$[…]` | `$[…]` | `$[…]` | `$[…]` | `[%]` |

*Table 10: Offline revenue captured by top-10 lists (*[business_summary.csv]*).*

### 4.7 Scalability (BQ7)

| User fraction | Events | Features (s) | Clustering (s) | ALS (s) | Total (s) | Events/s |
|---:|---:|---:|---:|---:|---:|---:|
| 25% … 100% | `[…]` | `[…]` | `[…]` | `[…]` | `[…]` | `[…]` |

*Table 11: Stage runtime after a warm-up run on `[Spark configuration]` (ALS uses `[SCALE_ALS_ITERS]` iterations here because scaling, not accuracy, is measured (*[scalability.csv]*)).*

> **[Figure 4: stage time and total time versus events with a linear reference]** *[scalability.png]*

`[1 paragraph: scaling behavior, dominant stage, limits of a single machine. If a physical cluster was used (course bonus): cluster description, number of workers, speed-up table and figure.]`

### 4.8 Comparison with the Literature
`[Required by the course: compare your numbers with published results on REES46 or similar e-commerce data (purchase-prediction PR-AUC / F1, recommendation Hit Rate / NDCG, segmentation structure), state which differences come from the protocol (sampling, split, metrics) and what that means for the effectiveness of your approach. Use 3–5 cited works; do not copy their wording.]`

### 4.9 Business Recommendations and Limitations

| Segment | Recommended model | Marketing action |
|---|---|---|
| `[Champions]` | `[from Tables 6–7]` | Early access, loyalty rewards, bundle upsell |
| `[At-Risk]` | `[…]` | Win-back offers with personalized picks |
| Browsers | `[…]` | Cart reminders and best-seller carousels |

*Table 12: Mapping from segments to model and action (derive from your own results; *[business_summary.csv]*).*

**Limitations.** (1) Offline revenue is a proxy, not an A/B test. (2) No quantity, margin, or stock data. (3) A user sample of `[USER_SAMPLE_PCT]%`, with `[N_months]` months of data and seasonality effects. (4) New users and new items cannot be evaluated offline (Section 4.4). (5) Event weights are assumptions; per-segment ALS models share the global hyper-parameters. (6) Segment names are heuristic.

---

## 5. Conclusions

`[One paragraph per contribution: what the segmented evaluation revealed that aggregate metrics hide; best propensity model and its lift; where personalization pays off; bundles and revenue; scalability. End with future work: sequence-aware models, hybrid popularity-ALS for cold start, real-time scoring with Structured Streaming, evaluation with an online experiment.]`

---

## References

(Numbered, APA style. Keep the entries below and add your own related-work citations.)

1. REES46. (2020). *eCommerce behavior data from multi-category store* [Data set]. `[URL and access date; check the dataset page for the required citation]`.
2. Hu, Y., Koren, Y., & Volinsky, C. (2008). Collaborative filtering for implicit feedback datasets. *Proceedings of the IEEE International Conference on Data Mining (ICDM)*, 263–272.
3. Han, J., Pei, J., & Yin, Y. (2000). Mining frequent patterns without candidate generation. *ACM SIGMOD Record, 29*(2), 1–12.
4. Meng, X., Bradley, J., Yavuz, B., Sparks, E., Venkataraman, S., Liu, D., … Talwalkar, A. (2016). MLlib: Machine learning in Apache Spark. *Journal of Machine Learning Research, 17*(34), 1–7.
5. Zaharia, M., Xin, R. S., Wendell, P., Das, T., Armbrust, M., Dave, A., … Stoica, I. (2016). Apache Spark: A unified engine for big data processing. *Communications of the ACM, 59*(11), 56–65.
6. `[RFM / customer segmentation reference]`
7. `[Purchase prediction on session data reference]`
8. `[Offline recommender evaluation / popularity bias reference]`
