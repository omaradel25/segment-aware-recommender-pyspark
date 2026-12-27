# Results

`2019-Oct+2019-Nov+2019-Dec_pct5/` — final run of `notebooks/segment_aware_recommender_pyspark.ipynb`: REES46, Oct-Dec 2019, 5% user sample (Colab free, 2 cores). All tables in the paper come from these files.

The REES46 store re-labelled part of its catalog in December (e.g. iPhones: `electronics.smartphone` -> `construction.tools.light`). Five files were therefore recomputed after giving every product its first observed category, and replace the first-run versions:
`top_departments.csv`, `top_bundles.csv`, `classification_results.csv`, `classification_feature_importance.csv/.png`, `eda_hour_dept.png`.
(Classification was also rerun with the corrected evaluator, which ranks by predicted probability.)

`category_check/` — evidence for the relabelling: label of three iPhone products by month, department revenue share by month with raw labels, and department tables with raw / most-frequent / first-seen labels.
