"""Paper figures from the result CSVs of one run (vector PDF, Times-like font, fixed series colours).

Usage (from the paper folder): python3 figures/make_figures.py ../results/<run folder> figures
"""
import json, sys, os, glob
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
from matplotlib import font_manager

R, OUT = sys.argv[1], sys.argv[2]
os.makedirs(OUT, exist_ok=True)

for f in glob.glob("/usr/share/texmf/fonts/opentype/public/tex-gyre/texgyretermes-*.otf"):
    font_manager.fontManager.addfont(f)

INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"
BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"
MODEL_STYLE = {                                                # the same colour and hatch for a model in every figure
    "Popularity":          dict(color=BLUE,   hatch=""),
    "ALS":                 dict(color=ORANGE, hatch="////"),
    "Recent interactions": dict(color=AQUA,   hatch="\\\\\\\\"),
}
plt.rcParams.update({
    "font.family": "TeX Gyre Termes", "mathtext.fontset": "stix", "font.size": 10,
    "axes.edgecolor": INK2, "axes.labelcolor": INK, "xtick.color": INK2, "ytick.color": INK2,
    "text.color": INK, "axes.linewidth": 0.6, "xtick.major.width": 0.6, "ytick.major.width": 0.6,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6, "axes.axisbelow": True,
    "axes.spines.top": False, "axes.spines.right": False, "legend.frameon": False,
    "hatch.linewidth": 0.6, "hatch.color": "white", "pdf.fonttype": 42,
})

def save(fig, name):
    fig.savefig(f"{OUT}/{name}.pdf", bbox_inches="tight", pad_inches=0.02)
    fig.savefig(f"{OUT}/{name}.png", dpi=160, bbox_inches="tight", pad_inches=0.02)
    plt.close(fig)

run = json.load(open(f"{R}/run_info.json"))
val_ts, test_ts = pd.Timestamp(run["val_start"]), pd.Timestamp(run["test_start"])
first_ts, last_ts = pd.Timestamp(run["first_event"]), pd.Timestamp(run["last_event"])

# 1. Daily events and revenue, with the three periods
d = pd.read_csv(f"{R}/daily_summary.csv", parse_dates=["day"])
fig, axes = plt.subplots(2, 1, figsize=(6.3, 3.6), sharex=True)
for ax, col, scale, label in ((axes[0], "events", 1e3, "Events (thousands)"),
                              (axes[1], "revenue", 1e6, "Revenue (million \\$)")):
    ax.axvspan(val_ts, test_ts, color="#f2f2f2", lw=0)
    ax.axvspan(test_ts, last_ts, color="#e3e3e3", lw=0)
    ax.plot(d.day, d[col] / scale, color=BLUE, lw=1.4)
    ax.set_ylabel(label.replace("\\$", "$"))
    ax.set_ylim(bottom=0)
    ax.grid(axis="x", visible=False)
ymax = axes[0].get_ylim()[1]
for x0, x1, txt in ((first_ts, val_ts, "fit"), (val_ts, test_ts, "validation"), (test_ts, last_ts, "test")):
    axes[0].text(x0 + (x1 - x0) / 2, ymax * 0.93, txt, ha="center", va="top", color=INK2, fontsize=9)
axes[1].xaxis.set_major_locator(mdates.MonthLocator(bymonthday=(1, 15)))
axes[1].xaxis.set_major_formatter(mdates.DateFormatter("%d %b"))
axes[1].set_xlim(first_ts.normalize(), last_ts)
save(fig, "daily_activity")

# 2. Purchases by hour (UTC)
h = pd.read_csv(f"{R}/purchases_by_hour.csv")
fig, ax = plt.subplots(figsize=(6.3, 2.2))
ax.bar(h.hour, h["count"] / 1e3, width=0.72, color=BLUE)
ax.set_xticks(range(0, 24, 2)); ax.set_xlim(-0.6, 23.6)
ax.set_xlabel("Hour of day (UTC)"); ax.set_ylabel("Purchases (thousands)")
ax.grid(axis="x", visible=False)
save(fig, "purchases_by_hour")

# 3. Silhouette by k for both clustering algorithms
k = pd.read_csv(f"{R}/segmentation_k_scores.csv")
fig, ax = plt.subplots(figsize=(4.6, 2.4))
for col, color, name in (("KMeans", BLUE, "K-Means"), ("BisectingKMeans", ORANGE, "Bisecting K-Means")):
    ax.plot(k.k, k[col], color=color, lw=2, marker="o", ms=5, mec="white", mew=1.2)
    ax.text(k.k.iloc[-1] + 0.15, k[col].iloc[-1], name, va="center", color=INK, fontsize=9)
ax.set_xlim(2.7, 9.9); ax.set_xticks(k.k)
ax.set_xlabel("Number of clusters $k$"); ax.set_ylabel("Silhouette")
save(fig, "silhouette")

# 4. Revenue share per segment before and after T
s = pd.read_csv(f"{R}/segment_profile.csv").set_index("segment")
order = ["Champions", "Lapsed (light browsing)", "Lapsed (heavy browsing)", "Browsers (no purchase)"]
s = s.loc[order]
fig, ax = plt.subplots(figsize=(6.3, 2.4))
y = range(len(order)); hgt = 0.36
ax.barh([i - hgt / 2 - 0.01 for i in y], s.pre_revenue_share_pct, height=hgt, color=BLUE, label="Before $T$")
ax.barh([i + hgt / 2 + 0.01 for i in y], s.post_revenue_share_pct, height=hgt, color=ORANGE, hatch="////", label="After $T$")
for i, (a, b) in enumerate(zip(s.pre_revenue_share_pct, s.post_revenue_share_pct)):
    ax.text(a + 0.8, i - hgt / 2 - 0.01, f"{a:.1f}%", va="center", fontsize=8.5, color=INK)
    ax.text(b + 0.8, i + hgt / 2 + 0.01, f"{b:.1f}%", va="center", fontsize=8.5, color=INK)
ax.set_yticks(list(y)); ax.set_yticklabels(order); ax.invert_yaxis()
ax.set_xlabel("Share of segment revenue (%)"); ax.set_xlim(0, 72)
ax.grid(axis="y", visible=False)
ax.legend(loc="lower right", fontsize=9)
save(fig, "revenue_share")

# 5. Feature importance of the selected classifier
imp = pd.read_csv(f"{R}/classification_feature_importance.csv", index_col=0)["importance"].head(12)[::-1]
nice = {"recency_days": "Days since last purchase", "cart_to_purchase": "Purchases per cart",
        "n_purchases": "Purchase events", "frequency": "Purchase sessions",
        "days_since_last_event": "Days since last event", "avg_order_item_price": "Mean purchase price",
        "monetary": "Total spend", "n_carts": "Cart events", "view_to_cart": "Carts per view",
        "n_sessions": "Sessions", "active_days": "Active days", "n_views": "View events",
        "n_categories": "Distinct categories", "n_brands": "Distinct brands"}
fig, ax = plt.subplots(figsize=(5.4, 3.0))
ax.barh([nice.get(i, i) for i in imp.index], imp.values, height=0.62, color=BLUE)
for i, v in enumerate(imp.values):
    ax.text(v + 0.002, i, f"{v:.3f}", va="center", fontsize=8, color=INK2)
ax.set_xlabel("Importance (Random Forest, mean decrease in impurity)")
ax.set_xlim(0, imp.max() * 1.18); ax.grid(axis="y", visible=False)
save(fig, "feature_importance")

# 6. Hit rate and NDCG by segment for popularity, ALS and recent interactions
m = pd.read_csv(f"{R}/metrics_by_segment_long.csv")
seg_order = ["Champions", "Lapsed (light browsing)", "Lapsed (heavy browsing)", "Browsers (no purchase)"]
short = {"Champions": "Champions", "Lapsed (light browsing)": "Lapsed,\nlight",
         "Lapsed (heavy browsing)": "Lapsed,\nheavy", "Browsers (no purchase)": "Browsers"}
models = ["Popularity", "ALS", "Recent interactions"]
fig, axes = plt.subplots(1, 2, figsize=(6.6, 2.7))
w = 0.26
for ax, metric, title in ((axes[0], "hit_rate", "Hit rate@10"), (axes[1], "ndcg", "NDCG@10")):
    for j, model in enumerate(models):
        vals = [float(m[(m.segment == sg) & (m.model == model)][metric].iloc[0]) for sg in seg_order]
        xs = [i + (j - 1) * (w + 0.02) for i in range(len(seg_order))]
        ax.bar(xs, vals, width=w, label=model, **MODEL_STYLE[model])
    ax.set_xticks(range(len(seg_order))); ax.set_xticklabels([short[sg] for sg in seg_order], fontsize=8.5)
    ax.set_title(title, fontsize=10, color=INK); ax.grid(axis="x", visible=False)
axes[0].legend(loc="upper center", bbox_to_anchor=(1.1, -0.2), ncol=3, fontsize=9)
fig.subplots_adjust(wspace=0.25)
save(fig, "ranking_by_segment")

# 7. Runtime per stage against data size
sc = pd.read_csv(f"{R}/scalability.csv")
fig, ax = plt.subplots(figsize=(5.4, 2.6))
xs = range(len(sc)); bottom = [0.0] * len(sc)
for col, color, hatch, name in (("features_sec", BLUE, "", "Features"), ("clustering_sec", ORANGE, "////", "Clustering"),
                                ("als_sec", AQUA, "\\\\\\\\", "ALS (3 iterations)")):
    ax.bar(xs, sc[col], bottom=bottom, width=0.55, color=color, hatch=hatch, label=name, edgecolor="white", linewidth=0.8)
    bottom = [b + v for b, v in zip(bottom, sc[col])]
for i, t in enumerate(sc.total_sec):
    ax.text(i, t + 4, f"{t:.0f} s", ha="center", fontsize=8.5, color=INK)
ax.set_xticks(list(xs)); ax.set_xticklabels([f"{p}%\n{e / 1e6:.1f}M events" for p, e in zip(sc.users_pct, sc.events)], fontsize=8.5)
ax.set_ylabel("Seconds"); ax.set_ylim(0, sc.total_sec.max() * 1.15); ax.grid(axis="x", visible=False)
ax.legend(loc="upper left", fontsize=8.5)
save(fig, "scalability")
print("figures written to", OUT)
