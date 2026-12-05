"""Compare audited end-semester experiments using aggregate receipts."""

import json
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard import common as ui

EVIDENCE = Path(__file__).resolve().parents[2] / "reports" / "end_semester" / "evidence"
MODELS = {
    "decision_tree": "Decision Tree",
    "seasonal_naive": "Seasonal naive",
    "weekday_mean": "Weekday mean",
    "lr_scaled": "Scaled linear model",
    "random_forest": "Random Forest",
}


def receipt(name):
    path = EVIDENCE / f"{name}.json"
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        st.warning(f"Experiment evidence is unavailable for {name}.")
        return None


def forecast_results():
    season = st.radio("Test period", ["Autumn 2024", "Winter 2024"], horizontal=True)
    autumn = season == "Autumn 2024"
    data = receipt("annual" if autumn else "forecasting")
    if data is None:
        return
    df = pd.DataFrame(data["overall"])
    pretty = {**MODELS, "mae": "MAE", "rmse": "RMSE", "wape": "WAPE (%)", "rows": "Rows"}
    st.caption("Evaluation coverage: autumn test targets run September to November. "
               "Winter test targets run 15 to 29 February.")
    test = df.query("split == 'test'").sort_values("mae")
    best = test.iloc[0]
    col1, col2, col3 = st.columns(3)
    col1.metric("Lowest test MAE shown", f"{best.mae:.2f}")
    col2.metric("Method", MODELS[best.model])
    col3.metric("Test rows per method", f"{best.rows:,}")
    df["wape"] *= 100
    df["model"] = df["model"].map(MODELS)
    st.dataframe(df.rename(columns={**pretty, "model": "Model", "split": "Split"}), hide_index=True)
    slices = pd.DataFrame(data["autumn_months"] if autumn else data["horizon"])
    x = "month" if autumn else "horizon_days"
    slices["model"] = slices["model"].map(MODELS)
    st.plotly_chart(px.line(slices, x=x, y="mae", color="model", markers=True,
                            labels={x: "Target month" if autumn else "Days ahead", "mae": "MAE (requests)"}))
    genetic = None if autumn else receipt("genetic")
    if genetic:
        st.subheader("Genetic search and blending")
        st.caption("Weights were selected on validation. Test scores were measured after the weights were frozen.")
        holdout = pd.DataFrame.from_dict(genetic["test"], orient="index").rename_axis("Method").reset_index()
        holdout["Method"] = holdout["Method"].map({**MODELS, "genetic": "Genetic blend", "equal": "Equal-weight blend"})
        holdout["wape"] *= 100
        st.dataframe(holdout.sort_values("mae").rename(columns=pretty), hide_index=True)


def closure_results():
    data = receipt("closure")
    if data is None:
        return
    st.caption(f"Same evaluator and the same {data['rows']:,} eligible February requests.")
    labels = {"p_naive_bayes": "Bernoulli Naive Bayes", "p_asof_category_rate": "As-of category rate"}
    df = pd.DataFrame([
        {"Model": labels[name], "PR area": v["areaUnderPR"], "ROC area": v["areaUnderROC"],
         "Brier loss": v["brier"], "Calibration error (%)": 100 * v["ece"],
         "Precision at 0.5 (%)": 100 * v["precision"], "Recall at 0.5 (%)": 100 * v["recall"]}
        for name, v in data["metrics"].items()
    ])
    st.dataframe(df, hide_index=True)
    bins = pd.DataFrame([
        {**row, "Model": labels[name]} for name, v in data["metrics"].items() for row in v["calibration"]
    ])
    fig = px.line(bins, x="predicted", y="observed", color="Model", markers=True, hover_data=["n"],
                  labels={"predicted": "Mean predicted probability", "observed": "Observed closure rate"})
    fig.add_shape(type="line", x0=0, x1=1, y0=0, y1=1, line={"dash": "dash", "color": "#747c8c"})
    st.plotly_chart(fig)


def pattern_results():
    data = receipt("broader-mining")
    if data is None:
        return
    st.caption("The category universe varies while the complete ZIP-week baskets stay fixed.")
    df = pd.DataFrame(data["runs"]).rename(columns={
        "size": "Categories", "support": "Support", "baskets": "Baskets", "frequent": "Frequent sets",
        "closed": "Closed sets", "aclose_seconds": "A-Close seconds", "reference_seconds": "Reference seconds",
        "parity": "Exact match",
    })
    st.dataframe(df[["Categories", "Support", "Baskets", "Frequent sets", "Closed sets",
                     "A-Close seconds", "Reference seconds", "Exact match"]], hide_index=True)


def cluster_results():
    data = receipt("clustering")
    if data is None:
        return
    st.caption(f"Assignments for {data['cells']:,} winter cells, compared by grid-cell key across four seeds.")
    df = pd.DataFrame(data["pairs"])
    df["method"] = df["method"].map({"kmeans": "Flat K-means", "bisecting": "Bisecting K-means"})
    summary = df.groupby(["method", "k"])["ari"].agg(["min", "median", "max"]).reset_index()
    st.dataframe(summary.rename(columns={"method": "Method", "k": "Clusters",
                                         "min": "Min ARI", "median": "Median ARI", "max": "Max ARI"}),
                 hide_index=True)
    st.caption("An ARI of 1 means two fits gave the same group assignments up to label names.")


ui.page_header("Experiment Results", "Archived report runs. All numbers are aggregate evaluation results.")
tabs = st.tabs(["Demand forecasting", "Closure calibration", "Frequent patterns", "Spatial stability"])
for tab, render in zip(tabs, [forecast_results, closure_results, pattern_results, cluster_results]):
    with tab:
        render()
