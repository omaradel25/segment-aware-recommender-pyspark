# Segment-Aware Recommendation and Purchase Prediction with PySpark

Course project for CMP735 Data Analytics and Business Intelligence, Cairo University, Faculty of Engineering, by Ahmed Elawam, Nada Zayed and Omar Adel.

The project segments the customers of an online store, predicts who will buy next, recommends products, and evaluates the results separately for each customer segment. The pipeline is written in PySpark and runs on Google Colab.

## Repository

| Path | Content |
|---|---|
| `notebooks/segment_aware_recommender_pyspark.ipynb` | Pipeline |
| `notebooks/segment_aware_recommender_pyspark_submission.ipynb` | Final run with its outputs |
| `results/` | Tables and figures of the final run |
| `paper/` | Paper: LaTeX sources (`main.tex`, `sections/`, `refs/`, `figures/`) and PDF |
| `bonus_submission/` | Bonus: the PySpark code on a two-laptop Spark cluster (code, evidence and `START-HERE.txt`) |
| `docs/` | Course requirements and paper template |

## Dataset

[REES46 eCommerce behavior data from multi-category store](https://rees46.com/en/open-cdp): view, cart and purchase events. The project uses October to December 2019 (177.5 million events) and a sample of 5% of the users with their complete histories (8.9 million events after cleaning, 393,216 users). The raw data are not part of this repository.

## Methodology

- **Time split:** the first 80% of the period is used for training, with its last 20% as a validation window; the rest is the test period. Models use only information available before the respective cutoff.
- **Segmentation:** K-Means and Bisecting K-Means on recency, frequency, spend and activity of the buyers; users without a purchase form a separate segment.
- **Purchase prediction:** Decision Tree, Random Forest and GBT, trained one time window earlier than they are tested and selected by cross-validated PR-AUC.
- **Recommendation:** implicit ALS (one global model, and one per segment) against popularity, segment popularity and recent interactions, with repeats allowed and for new products only.
- **Bundles:** FP-Growth on the products bought in one session.
- **Evaluation:** hit rate, precision, recall, NDCG, catalog coverage and offline revenue, overall and per segment, and runtime against data size.

## Running the notebook

1. Open `notebooks/segment_aware_recommender_pyspark.ipynb` in Google Colab, preferably with a High-RAM runtime.
2. Run all cells and allow access to Google Drive. The data are downloaded automatically. On two cores, the final run took about three hours, plus about 19 minutes to download and sample the months the first time.
3. Results are saved to `MyDrive/ecom/results/`.

For a quick test on artificial data, set `USE_SYNTHETIC = True` in the configuration cell. A local run needs Java 17 and the packages in `requirements.txt`. The random seed is fixed, and the classifier samples users and assigns cross-validation folds by a hash of the user id. ALS scores, cluster sizes and timings can still vary slightly between runs, because Spark does not guarantee the order of rows. `run_info.json` records the configuration and software versions of each run.

To build the paper, run `latexmk -pdf main.tex` in `paper/` (or `pdflatex`, `bibtex` and `pdflatex` twice), or upload the folder to Overleaf. The paper follows the course template: Times New Roman 13 pt, 1.5 line spacing, and numbered references in APA style.

## Results of the final run

- 2.4% of the users known before the split generated 61.8% of the revenue before it.
- A Random Forest ranked next-period buyers with a PR-AUC of 0.270 (buyer rate 3.7%); the 10% of users with the highest scores contained 51% of the buyers.
- With repeats allowed, ALS reached an NDCG@10 of 0.116 against 0.071 for popularity, a gain of 28% to 83% across segments. A list of each user's most recent products was better still (0.143) and beat ALS in every segment.
- For products new to the user, popularity (NDCG@10 0.059) beat ALS (0.052). Separate ALS models per segment did not improve on one global model.
- ALS recommendations captured 27.7% more offline revenue than popularity, and recent interactions 32.5% more.
- The runtime grew 3.2 times for 4.0 times more data on two cores.

## Limitations

The evaluation is offline and does not measure causal effects. The event weights are assumptions. Users and products first seen in the test period cannot be evaluated. The data are a 5% user sample from three months that include Black Friday and the pre-Christmas season.
