# Project C: Customer Segmentation, Purchase Prediction & Segment-Aware Recommendations

## 1. Executive Summary & Project Goals

This project implements an end-to-end distributed PySpark pipeline on the **REES46 Multi-Category Store eCommerce Behavior Dataset** (configurable months from `2019-Oct` to `2020-Apr`; default Oct–Dec 2019; each month is downloaded automatically, sampled by user, and the raw file deleted) to connect customer segmentation with purchase prediction, personalized collaborative filtering, and market-basket cross-selling.

### Core Research & Business Goals
1. **Maximize Revenue per Customer:** Move beyond one-size-fits-all "most popular" lists by tailoring product recommendations and cross-sell bundles to distinct customer behavioral segments.
2. **Leakage-Free Behavioral & RFM Segmentation:** Partition customers using strictly pre-split behavioral and Recency–Frequency–Monetary (RFM) features (plus a dedicated `"Browsers"` cohort for zero-purchase users), comparing K-Means and Bisecting K-Means against rule-based RFM quintiles.
3. **Next-Period Purchase Propensity Modeling:** Predict which active users will make a purchase in the holdout test window using distributed classification pipelines (`DecisionTree`, `RandomForest`, `GBT`) tuned via cross-validation on imbalanced-class metrics (PR-AUC).
4. **Segment-Aware Recommendation & Cross-Sell Evaluation:** Train an implicit-feedback **ALS** recommender and **FP-Growth** association-rule miner on pre-split events, then evaluate ranking quality (**Hit Rate@K**, **NDCG@K**, **Catalog Coverage@K**) and **offline revenue captured** *both overall and broken down by customer segment*.
5. **Distributed Scalability Analysis:** Benchmark wall-clock execution time across increasing user sample fractions (25%, 50%, 75%, 100%) on a fixed Spark configuration.

---

## 2. Dataset Overview & Preprocessing Rules

* **Source:** Kaggle `mkechinov/ecommerce-behavior-data-from-multi-category-store` (monthly files `<month>.csv.gz`, downloaded from `https://data.rees46.com/datasets/marketplace/`).
* **Unit of Observation:** One row per user interaction event (`view`, `cart`, `remove_from_cart`, `purchase`).

### Schema & Handling Notes

| Column | Raw Type | Target Type | Preprocessing & Domain Notes |
| :--- | :--- | :--- | :--- |
| `event_time` | `StringType` | `TimestampType` | Strip trailing `" UTC"` and parse to UTC timestamp for chronological splitting. |
| `event_type` | `StringType` | `StringType` | Filter strictly to `{'view', 'cart', 'remove_from_cart', 'purchase'}`. `remove_from_cart` is absent in the October 2019 file; the pipeline adapts (constant features are dropped) and the funnel is also computed per session. |
| `product_id` | `LongType` | `LongType` | Unique item identifier; cast to integer index if required by ALS. |
| `category_id` | `LongType` | `LongType` | Numeric category identifier (populated even when `category_code` is null). |
| `category_code` | `StringType` | `StringType` | Dot-separated hierarchy (e.g., `electronics.smartphone`); high null rate—retain rows. |
| `brand` | `StringType` | `StringType` | Brand string; high null rate—retain rows and fill `"unknown"` only for display/grouping. |
| `price` | `DoubleType` | `DoubleType` | Filter out nulls and `price <= 0`. |
| `user_id` | `LongType` | `LongType` | Customer identifier. User-level sampling filters on `user_id` to preserve complete histories. |
| `user_session` | `StringType` | `StringType` | Browsing session ID used to group purchase baskets for FP-Growth. |

* **Quantity Assumption:** No `quantity` column exists; each `purchase` event represents one unit purchased at `price`.
* **Chronological Split (No Data Leakage):** Split events at timestamp cutoff $T$ (default: 80% of the time span for training, 20% for testing, with an internal validation slice inside the train period; `SPLIT_DATE` / `VAL_DATE` can fix the dates explicitly). All RFM/behavioral features, cluster assignments, ALS factor matrices, and FP-Growth rules are computed strictly from events where $\text{event\_time} < T$. Ground-truth labels and test purchase baskets come strictly from `purchase` events where $\text{event\_time} \ge T$ for users seen prior to $T$.

---

## 3. Business Questions & How Each Is Calculated

### BQ1: Where does the `view` $\rightarrow$ `cart` $\rightarrow$ `purchase` funnel lose customers, and when do peak conversions occur?
* **Goal:** Quantify drop-off across funnel stages and identify temporal and category-level revenue drivers.
* **Calculation:**
  * Group events by `event_type` to compute total event counts $N_{\text{view}}, N_{\text{cart}}, N_{\text{remove}}, N_{\text{purchase}}$ and unique active users `COUNT(DISTINCT user_id)` per stage.
  * Compute stage-to-stage and end-to-end conversion rates:
    $$\text{View-to-Cart Rate} = \frac{N_{\text{cart}}}{N_{\text{view}}}, \quad \text{Cart-to-Purchase Rate} = \frac{N_{\text{purchase}}}{N_{\text{cart}}}, \quad \text{Cart Abandonment Proxy} = \frac{N_{\text{remove}}}{N_{\text{cart}}}$$
    $$\text{Overall View-to-Purchase Rate} = \frac{N_{\text{purchase}}}{N_{\text{view}}}$$
  * Also compute a **session-level funnel** (sessions with a view, with a cart, with a purchase; share of purchase sessions without a cart), because event ratios overstate cart→purchase conversion when purchases bypass the cart.
  * Aggregate `purchase` rows by date, hour of day, and top-level department (`split(category_code, '\\.')[0]`) to compute gross merchandise value ($\sum \text{price}$) and average order/item value.

---

### BQ2: Which customer segments exist in the store, and which segments drive the largest share of revenue?
* **Goal:** Discover distinct behavioral cohorts and quantify revenue concentration across segments.
* **Calculation:**
  * **Pre-Split Feature Engineering (per `user_id`):**
    * *Recency ($R$):* Days between the user's last pre-split purchase (or last pre-split event) and cutoff $T$.
    * *Frequency ($F$):* Count of distinct purchase sessions (`COUNT(DISTINCT user_session)` where `event_type = 'purchase'`) in the train window.
    * *Monetary ($M$):* Total pre-split spend $\sum \text{price}$ across `purchase` events, plus average item price.
    * *Engagement & Exploration:* Counts of `view`, `cart`, `remove_from_cart`, total sessions, active days, distinct `category_id` count, distinct `brand` count, and pre-split `purchase / view` ratio.
  * **Clustering & Comparison:**
    * Separate users with $F = 0$ (zero pre-split purchases) into an explicit `"Browsers"` segment so non-buyers do not distort monetary centroids.
    * Apply $\log(1 + x)$ to skewed non-negative features, assemble via `VectorAssembler`, and scale via `StandardScaler(withMean=False)`.
    * Fit **K-Means** and **Bisecting K-Means** for $k \in \{3, 4, 5, 6, 7, 8\}$; select $k$ using **Silhouette Score** (`ClusteringEvaluator`) and the within-cluster sum of squared errors (WSSSE) elbow curve, and cross-tabulate against rule-based RFM quintiles.
  * **Revenue Share per Segment ($s$):**
    $$\text{Revenue Share}_s = \frac{\sum_{u \in s} \text{Revenue}_u}{\sum_{\text{all } u} \text{Revenue}_u}$$
    *(Computed separately on pre-split and post-split purchases to measure revenue stability.)*

---

### BQ3: Which users are most likely to purchase in the next period, and which behavioral signals best predict conversion?
* **Goal:** Build a purchase-propensity classifier to prioritize marketing outreach and examine whether `"Browsers"` convert at meaningfully different rates than prior buyers.
* **Calculation:**
  * **Target Definition:** For each user observed before $T$, define binary label $y_u = 1$ if user $u$ records $\ge 1$ `purchase` event in the test window ($\text{event\_time} \ge T$), and $y_u = 0$ otherwise.
  * **Model Training & Tuning:** Train `DecisionTreeClassifier`, `RandomForestClassifier`, and `GBTClassifier` inside a Spark ML `Pipeline` using `CrossValidator` and `ParamGridBuilder` on pre-split features.
  * **Class imbalance:** minority-class weighting (square root of the class ratio) and automatic removal of constant features.
  * **Evaluation Metrics:**
    * Primary tuning metric: **PR-AUC** (`BinaryClassificationEvaluator(metricName="areaUnderPR")`), chosen because next-period buyers are a minority class.
    * Secondary metrics: **ROC-AUC**, buyer-class **Precision / Recall / F1**, **top-decile lift**, and accuracy (reported but uninformative at ~98% majority share), compared against a majority-class baseline, alongside feature importance rankings and segment-level conversion rates $P(y_u = 1 \mid u \in s)$.

---

### BQ4: Do personalized ALS recommendations outperform "most popular" baselines, and which segments benefit most?
* **Goal:** Test whether collaborative filtering improves top-$K$ next-item prediction over non-personalized and segment-popular baselines, and identify where personalization adds the greatest lift.
* **Calculation:**
  * **Implicit-Feedback Preference Matrix:** Weight pre-split user–item interactions using configurable weights ($w_{\text{view}} = 1.0, w_{\text{cart}} = 3.0, w_{\text{purchase}} = 5.0$), aggregate per `(user_id, product_id)`, and transform via $r_{u,i} = \log(1 + \sum w_{\text{event}})$. Fit `ALS(implicitPrefs=True)` tuned on the validation slice.
  * **Baselines:**
    1. *Global Popularity:* Top-$K$ products ranked by pre-split purchase (or weighted interaction) volume across all users.
    2. *Segment Popularity:* Top-$K$ products ranked within each user's assigned segment $s$.
  * **Top-$K$ Evaluation Metrics (e.g., $K = 10$):** For each test-period buyer $u$ with ground-truth purchased item set $G_u$ and top-$K$ recommended list $R_u = [i_1, \dots, i_K]$:
    * **Hit Rate@K:** $\text{HR@K}(u) = \mathbb{I}\!\left(|R_u \cap G_u| > 0\right)$
    * **Precision@K & Recall@K:**
      $$\text{Precision@K}(u) = \frac{|R_u \cap G_u|}{K}, \quad \text{Recall@K}(u) = \frac{|R_u \cap G_u|}{\max(|G_u|, 1)}$$
    * **NDCG@K:**
      $$\text{DCG@K}(u) = \sum_{j=1}^{K} \frac{\mathbb{I}(i_j \in G_u)}{\log_2(j + 1)}, \quad \text{NDCG@K}(u) = \frac{\text{DCG@K}(u)}{\text{IDCG@K}(u)}$$
    * **Catalog Coverage@K:**
      $$\text{Coverage@K} = \frac{\left|\bigcup_{u} R_u\right|}{|\mathcal{I}_{\text{catalog}}|}$$
  * **Per-Segment Breakdown:** Average $\text{HR@K}(u)$ and $\text{NDCG@K}(u)$ within each segment $s$ (reporting segment user count $N_s$ alongside lift over Global and Segment Popularity).

---

### BQ5: Which product pairs are frequently co-purchased for bundling, and what is the offline revenue captured per segment?
* **Goal:** Extract high-lift cross-sell bundles and translate recommendation accuracy into segment-level monetary value and marketing actions.
* **Calculation:**
  * **Association Rules (`FPGrowth`):** Group pre-split `purchase` rows by `user_session` into deduplicated item baskets $B_t = \text{collect\_set}(\text{product\_id})$. Run Spark `FPGrowth` (`minSupport`, `minConfidence`) to extract rules $A \Rightarrow B$:
    $$\text{Support}(A \cup B) = \frac{|\{t : A \cup B \subseteq B_t\}|}{|\mathcal{B}|}, \quad \text{Confidence}(A \Rightarrow B) = \frac{\text{Support}(A \cup B)}{\text{Support}(A)}, \quad \text{Lift}(A \Rightarrow B) = \frac{\text{Confidence}(A \Rightarrow B)}{\text{Support}(B)}$$
    Filter rules with $\text{Lift} > 1.0$ and join `product_id` back to `category_code` and `brand` to surface interpretable cross-sell pairs.
  * **Offline Revenue Captured per Segment ($s$):** For each item $i$ in the catalog, compute its pre-split average unit price $\overline{p}_i$. Sum the value of correctly recommended top-$K$ items purchased in the test window across evaluated users in segment $s$:
    $$\text{Offline Revenue Captured}_s = \sum_{u \in s} \sum_{i \in (R_u \cap G_u)} \overline{p}_i$$
    *(Reported explicitly as an offline upper-bound/descriptive proxy rather than causal A/B lift.)*

---

### BQ6: How sensitive are recommendation quality and catalog diversity to interaction weighting and seen-item filtering?
* **Goal:** Validate design choices in the ALS pipeline through controlled ablation experiments.
* **Calculation:**
  * Re-run ALS evaluation on the validation/test split while varying:
    1. **Event Weights:** Default (`1 / 3 / 5`), balanced (`1 / 2 / 3`), purchase-heavy (`1 / 4 / 10`), and purchase-only (`0 / 0 / 1`).
    2. **Repeat-Purchase Filtering (`EXCLUDE_SEEN`):** Compare `EXCLUDE_SEEN = False` (allowing repeat replenishment recommendations) vs. `EXCLUDE_SEEN = True` (forcing novel product discovery).
  * Compare changes in **Hit Rate@K**, **NDCG@K**, and **Catalog Coverage@K** across segments (especially repeat buyers vs. `"Browsers"`).

---

### BQ7: How does the end-to-end Spark pipeline scale as data volume increases?
* **Goal:** Empirically verify distributed execution behavior as user sample size grows.
* **Calculation:**
  * Fix Spark driver/executor memory and shuffle partitions (`spark.sql.shuffle.partitions`).
  * Run feature engineering, clustering, and ALS fitting across **25%, 50%, 75%, and 100%** of the user sample (`USER_SAMPLE_PCT` sub-fractions), recording the median wall-clock seconds per stage (features, clustering, ALS) after a warm-up run and plotting runtime and throughput (events/sec) against input event count.