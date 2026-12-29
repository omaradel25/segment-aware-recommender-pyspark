"""Spark steps for the two-laptop cluster experiment (run by bonus.py).
The functions are taken from the project notebook (commit 5bf5ec3) and applied to one Parquet file
of the sampled October data. The experiment does not change any result of the main run.
"""

from pyspark.sql import functions as F
from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.recommendation import ALS

SEED = 42
EVENT_WEIGHTS = {"view": 1.0, "cart": 3.0, "purchase": 5.0}
ALS_ITERS = 8

def first_category(events):
    """Give every product the first category label it has in `events`.

    The store re-labelled about 18% of its products in December (some smartphones became "construction.tools.light").
    For model features, `events` must contain only events before the cutoff, so that no later label is used."""
    first = (events.filter(F.col("category_code").isNotNull())
                   .groupBy("product_id").agg(F.min(F.struct("event_ts", "category_id", "category_code")).alias("m"))
                   .select("product_id", F.col("m.category_id").alias("first_id"), F.col("m.category_code").alias("first_code")))
    return (events.join(F.broadcast(first), "product_id", "left")
                  .withColumn("category_id", F.coalesce("first_id", "category_id"))
                  .withColumn("category_code", F.coalesce("first_code", "category_code"))
                  .drop("first_id", "first_code"))


def build_index(df, col, out):
    s = df.select(F.col(col).cast("string").alias("k")).distinct()
    m = StringIndexer(inputCol="k", outputCol="idx", stringOrderType="alphabetAsc").fit(s)
    return m.transform(s).select(F.col("k").cast("long").alias(col), F.col("idx").cast("int").alias(out))


def build_user_features(df, cutoff):
    """RFM, activity, funnel and price features from the events before `cutoff`."""
    tr = first_category(df.filter(F.col("event_ts") < F.lit(cutoff)))
    is_view, is_purchase = F.col("event_type") == "view", F.col("event_type") == "purchase"
    beh = tr.groupBy("user_id", "user_idx").agg(
        F.sum(is_view.cast("int")).alias("n_views"),
        F.sum((F.col("event_type") == "cart").cast("int")).alias("n_carts"),
        F.sum((F.col("event_type") == "remove_from_cart").cast("int")).alias("n_removes"),
        F.sum(is_purchase.cast("int")).alias("n_purchases"),
        F.count("*").alias("n_events"),
        F.countDistinct("user_session").alias("n_sessions"),
        F.countDistinct("category_id").alias("n_categories"),
        F.countDistinct("brand").alias("n_brands"),
        F.countDistinct(F.to_date("event_ts")).alias("active_days"),
        F.datediff(F.lit(cutoff), F.max("event_ts")).alias("days_since_last_event"),   # any event type
        F.datediff(F.lit(cutoff), F.min("event_ts")).alias("tenure_days"),
        F.avg(F.when(is_view, F.col("price"))).alias("avg_viewed_price"),
        F.max(F.when(is_view, F.col("price"))).alias("max_viewed_price"),
        F.avg(F.when(is_purchase, F.col("price"))).alias("avg_order_item_price"))
    rfm = (tr.filter(is_purchase).groupBy("user_id")
             .agg(F.max("event_ts").alias("last_purchase"),
                  F.countDistinct("user_session").alias("frequency"),
                  F.sum("price").alias("monetary"))
             .withColumn("recency_days", F.datediff(F.lit(cutoff), F.col("last_purchase")).cast("double")))
    out = beh.join(rfm.select("user_id", "recency_days", "frequency", "monetary"), "user_id", "left")
    return (out
        .withColumn("view_to_cart",       F.col("n_carts") / (F.col("n_views") + 1.0))
        .withColumn("cart_to_purchase",   F.col("n_purchases") / (F.col("n_carts") + 1.0))
        .withColumn("cart_abandon_rate",  F.col("n_removes") / (F.col("n_carts") + 1.0))
        .withColumn("events_per_session", F.col("n_events") / F.greatest(F.col("n_sessions"), F.lit(1))))


SEG_COLS = ["recency_days", "frequency", "monetary", "n_views", "n_carts", "active_days"]

def build_segment_matrix(features_df):
    """Log-transformed and scaled features of the buyers. They are not centred: Bisecting K-Means cannot split a root centred at 0."""
    buyers = features_df.filter(F.col("recency_days").isNotNull())
    logged = buyers.select("user_id", "user_idx", *SEG_COLS, *[F.log1p(F.col(c)).alias("log_" + c) for c in SEG_COLS])
    assembled = VectorAssembler(inputCols=["log_" + c for c in SEG_COLS], outputCol="features").transform(logged)
    scaled = StandardScaler(inputCol="features", outputCol="scaled_features").fit(assembled).transform(assembled)
    return buyers, scaled


def make_interactions(end_ts, df, weights=EVENT_WEIGHTS):
    """(user_idx, item_idx, score) from the events before end_ts, with score = log(1 + sum of event weights)."""
    d = df
    weight_of = F.create_map([F.lit(x) for kv in weights.items() for x in kv])
    return (d.filter(F.col("event_ts") < F.lit(end_ts))
             .withColumn("w", weight_of[F.col("event_type")]).filter(F.col("w") > 0)
             .groupBy("user_idx", "item_idx").agg(F.log1p(F.sum("w")).alias("score")))


def fit_als(inter, rank, reg, alpha, iters=None):
    return ALS(userCol="user_idx", itemCol="item_idx", ratingCol="score", implicitPrefs=True, rank=rank, regParam=reg,
               alpha=alpha, maxIter=iters or ALS_ITERS, coldStartStrategy="drop", nonnegative=True, seed=SEED).fit(inter)


def run(spark, path, report):
    # The driver reads one real input shard. Arrow distributes it to Spark, so
    # Laptop 2 needs neither Drive access nor a matching local filesystem.
    import pyarrow.parquet as pq
    table = pq.ParquetFile(path).read()
    required = {"user_id", "product_id", "event_type", "event_ts", "price",
                "user_session", "category_id", "category_code", "brand"}
    if not required.issubset(table.column_names):
        raise ValueError(f"Wrong input. Missing fields: {sorted(required - set(table.column_names))}")
    print(f"Input: {path.name} ({table.num_rows:,} rows)", flush=True)
    raw = spark.createDataFrame(table).repartition(16)
    ev = (raw.filter(F.col("user_id").isNotNull() & F.col("product_id").isNotNull()
                     & F.col("event_ts").isNotNull() & (F.col("price") > 0))
             .filter(F.col("event_type").isin("view", "cart", "remove_from_cart", "purchase"))
             .dropDuplicates().cache())
    b = ev.agg(F.min("event_ts").alias("mn"), F.max("event_ts").alias("mx")).first()
    if not b.mn or b.mn == b.mx:
        raise ValueError("No useful time range. Check the staged Parquet part.")
    cutoff = b.mn + (b.mx - b.mn) * 0.8
    users = build_index(ev, "user_id", "user_idx")
    items = build_index(ev, "product_id", "item_idx")
    data = ev.join(users, "user_id").join(items, "product_id").cache()
    report("Preparation", input_rows=table.num_rows, clean_events=data.count(), cutoff=str(cutoff))
    ev.unpersist()

    features = build_user_features(data, cutoff).cache()
    report("User features", users=features.count())

    _, matrix = build_segment_matrix(features)
    matrix = matrix.cache()
    kmeans = KMeans(featuresCol="scaled_features", k=3, seed=SEED).fit(matrix)
    report("K-Means", k=3, cluster_sizes=list(kmeans.summary.clusterSizes))
    matrix.unpersist()
    features.unpersist()

    pairs = make_interactions(cutoff, data).cache()
    model = fit_als(pairs, rank=30, reg=0.2, alpha=3, iters=3)
    report("Implicit ALS", pairs=pairs.count(), user_factors=model.userFactors.count(),
           item_factors=model.itemFactors.count(), rank=30, reg=0.2, alpha=3, iterations=3)

