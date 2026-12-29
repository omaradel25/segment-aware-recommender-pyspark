# Results

`2019-Oct+2019-Nov+2019-Dec_pct5_v2/` contains the output of the final run, which the paper reports: October to December 2019, 5% of users, Google Colab with two cores, Spark 4.2.1. With the sampled months restored from Google Drive, the run took about three hours; downloading and sampling the months the first time takes about 19 minutes more. `run_info.json` records the configuration and software versions. The executed notebook is `notebooks/segment_aware_recommender_pyspark_submission.ipynb`; in this copy, only the cells from the ALS tuning onward kept their outputs.

The figures in `paper/figures/` are drawn from this run with `python3 figures/make_figures.py ../results/2019-Oct+2019-Nov+2019-Dec_pct5_v2 figures`, run in `paper/`. The PNG files in the run folder are the notebook's own plots.

## Category labels

The store re-labelled part of its catalog in December 2019. For example, the smartphones 1002544, 1004237 and 1005106 change from `electronics.smartphone` (2053013555631882655) to `construction.tools.light` (2232732093077520756). In the sample, 22,397 of 123,708 products (18.1%) have more than one category code, and they account for 76.9% of the purchase revenue.

With the raw labels, the revenue share of electronics falls from 84.7% in October and 83.3% in November to 7.6% in December, while construction rises from 0.4% to 65.1%. The pipeline therefore uses the first label of each product.
