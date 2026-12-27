# Results

`2019-Oct+2019-Nov+2019-Dec_pct5/` - output of one complete run of `notebooks/segment_aware_recommender_pyspark_submission.ipynb`: REES46, October to December 2019, 5% user sample, Google Colab (2 cores, Spark 4.2.1), about four hours. Every table and figure in the paper comes from this folder.

Notes
- The two lapsed buyer clusters are named `At-Risk High-Value (C0)` and `(C1)` in the CSV files. The numbering is arbitrary and can change between runs. In the paper C0 is the cluster with few views (light buyers) and C1 the one with many views (heavy browsers); in this run the notebook's C0 is the heavy-browser cluster and C1 the light-buyer cluster.
- Classification metrics (`classification_results.csv`) and the data, funnel and bundle tables reproduced to within 0.0001 between two runs; segmentation sizes, ALS metrics and timings vary slightly.

## Why every product gets one category

The store re-labelled part of its catalog in December 2019, so the raw `category_code` of the same product changes over time. The notebook therefore assigns each product the first category it was observed with (section 3 of the notebook). Evidence from the raw labels (5% sample):

| Product | Oct / Nov label (category_id) | Dec label (category_id) |
|---|---|---|
| 1002544 (smartphone) | electronics.smartphone (2053013555631882655) | construction.tools.light (2232732093077520756) |
| 1004237 (smartphone) | electronics.smartphone (2053013555631882655) | construction.tools.light (2232732093077520756) |
| 1005106 (smartphone) | electronics.smartphone (2053013555631882655) | construction.tools.light (2232732093077520756) |

- 22,397 of 123,708 products (18.1%) carry more than one category code; they account for 76.9% of the purchase revenue.
- With the raw labels, the revenue share of electronics falls from 84.7% (October) and 83.3% (November) to 7.6% (December), and construction rises from 0.4% to 65.1%. With one label per product the largest departments are electronics (79.2%), appliances, computers and apparel (`top_departments.csv`).
