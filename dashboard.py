"""Launch from the repository root with python -m streamlit run dashboard.py."""

import json
import os

import pandas as pd
import streamlit as st

from synthhealth import data, models

st.set_page_config(page_title="SynthHealth | Survey benchmark", layout="wide")
st.title("SynthHealth")
st.caption(
    "CDC health indicators · Survey simulations for learning and evaluation · No clinical use"
)
files = sorted((data.OUT / "runs").glob("*.json"))
if not files:
    st.info("Run python -m synthhealth data and python -m synthhealth run first.")
    st.stop()
choice = st.selectbox("Experiment", files, format_func=lambda p: p.stem)
r = json.loads(choice.read_text(encoding="utf8"))
m = r["metrics"]
overview, explore, generate, quality, privacy = st.tabs(
    ["Overview", "Survey", "Generator", "Fidelity", "Overlap"]
)
with overview:
    a, b, c = st.columns(3)
    a.metric("Real training rows", f"{r['config']['rows']:,}")
    b.metric("Real ROC-AUC", f"{m['real_roc_auc']:.3f}")
    c.metric("Synthetic ROC-AUC", f"{m['synthetic_roc_auc']:.3f}")
    st.subheader("Predictive utility on the same held-out respondents")
    scores = pd.DataFrame(
        {
            k: {
                metric: m[k + "_" + metric]
                for metric in [
                    "roc_auc",
                    "average_precision",
                    "precision",
                    "recall",
                    "f1",
                ]
            }
            for k in ("real", "synthetic", "augmented")
        }
    )
    st.dataframe(scores.T)
    st.caption(
        "The augmented model sees twice the training rows. Precision, recall and F1 use a fixed threshold of 0.5."
    )
    st.json(r["config"], expanded=False)
with explore:
    st.write("Age is a group code. Outcomes describe the survey label.")
    if (data.OUT / "survey.png").exists():
        st.image(str(data.OUT / "survey.png"))
    else:
        st.info("Run python -m synthhealth eda to create the survey figure.")
with generate:
    st.write(
        "Generate from the latest locally trained model. The experiment selector above controls the reports."
    )
    allowed = ("copula",) if os.getenv("BASELINE_ONLY") else models.NAMES
    names = [n for n in allowed if models.path(n).is_file()]
    if names:
        name = st.selectbox("Local model", names)
        count = st.number_input("Rows", 1, 1000, 50)
        seed = st.number_input("Random seed", 0, 2147483647, 42)
        if st.button("Generate sample"):
            df = models.draw(name, models.load(name), count, seed)
            if data.valid_rows(df).all():
                st.dataframe(df)
                st.download_button(
                    "Save sample locally",
                    df.to_csv(index=False),
                    "survey_sample.csv",
                    "text/csv",
                )
            else:
                st.error("Invalid sample. Check the model.")
    else:
        st.info("Run a model locally first.")
with quality:
    st.subheader("Total variation distance by field")
    st.write(
        "Smaller values mean closer category frequencies. This alone cannot show that relationships survived."
    )
    st.bar_chart(pd.Series(r["total_variation"], name="Distance"))
    st.json(
        {
            k: m[k]
            for k in [
                "correlation_mae",
                "undefined_pairs",
                "bmi_ks",
                "bmi_wasserstein",
                "invalid_fraction",
            ]
        }
    )
with privacy:
    st.write(
        "How often does a generated or held-out profile match training data? Common survey answers can coincide. These checks cannot establish anonymity."
    )
    st.dataframe(
        pd.DataFrame(
            {
                k: {s: m[k + "_" + s] for s in ["match", "singleton_match", "distance"]}
                for k in ["synthetic", "holdout"]
            }
        ).T
    )
    st.caption(
        "Singleton matches refer to profiles appearing once in training. Distance is a sampled median nearest-neighbour distance."
    )
