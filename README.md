# SynthHealth · Can synthetic survey data preserve predictive utility?

A local Python benchmark for the [CDC Diabetes Health Indicators survey](https://doi.org/10.24432/C53919). It compares an empirical Gaussian copula, CTGAN and TVAE, then evaluates the same classifier on held-out survey responses. Built for ML education and reproducible experimentation.

**[Windows walkthrough](WINDOWS.md)** · [Analysis notebook](notebooks/01_survey_and_synthesis.ipynb) · [Evaluation code](synthhealth/evaluation.py) · [Model card](reports/model_card.md)

![Training survey BMI distribution and outcome rates across age groups and blood pressure responses](reports/survey.png)

## Pilot results

One stratified split. Each generator trained on the same 10,000 respondents and produced 10,000 rows. Logistic regression was refit for each source and evaluated on the same 50,736 real holdout rows. The two neural pilots each used 10 epochs. Values below are from the supplied aggregate reports.

| Classifier training source | ROC-AUC | Average precision | Recall at 0.5 | Within-sample repeats |
|---|---:|---:|---:|---:|
| Original responses | 0.8178 | 0.3893 | 15.56% | — |
| [Gaussian copula](reports/copula-logistic-10000-e0-s42.json) | 0.8138 | 0.3821 | 2.93% | 0.45% |
| [CTGAN](reports/ctgan-logistic-10000-e10-s42.json) | 0.6592 | 0.2266 | 0.00% | 0.04% |
| [TVAE](reports/tvae-logistic-10000-e10-s42.json) | 0.5520 | 0.1841 | 0.98% | 95.99% |

**The key finding** is that the copula experiment preserved much of the classifier's ranking performance while recall dropped by 12.63 percentage points. Inspect calibration and threshold selection on a separate validation partition. The TVAE pilot produced only 401 unique profiles and 140 undefined pairwise correlations. Check constant fields, encoding and convergence before considering this generator for further use. Ten epochs and a single seed cannot determine which model family wins in general.

## Run locally

Use Python 3.12 in an isolated environment. On Windows follow [the numbered PowerShell instructions](WINDOWS.md). For macOS or Linux use the following from the project root.

~~~bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pytest -q
python -m synthhealth data
python -m synthhealth eda
python -m synthhealth run --model copula --rows 10000
python -m synthhealth generate --count 100
python -m streamlit run dashboard.py --server.address 127.0.0.1
~~~

Launch the API in a second terminal using the same environment.

~~~bash
python -m uvicorn synthhealth.api:app --host 127.0.0.1 --port 8000
~~~

Explore [Streamlit](http://127.0.0.1:8501) and [FastAPI](http://127.0.0.1:8000/docs). The local API serves the JSON baseline. For the CPU demo with Docker, first generate the local baseline, stop the two native servers, then run docker compose up --build. The services read the artifacts directory and bind only to loopback.

## Experiments and code map

- [Data](synthhealth/data.py) verifies the UCI CSV hash, checks the schema and removes ID before splitting. The fixed 80/20 split uses seed 42. A stratified training subset keeps a laptop run small. Use --rows 0 to fit on all training respondents.
- [Models](synthhealth/models.py) learns discrete marginal distributions with a rank-based Gaussian dependence estimate or uses [CTGAN and TVAE](https://github.com/sdv-dev/CTGAN). The neural pilots treat all category codes as discrete.
- [CLI](synthhealth/__main__.py) fits, samples and evaluates each model. Reports in artifacts/runs include configuration, package versions, utility, overlap and distribution metrics. The latest local checkpoint for each model is replaced on retraining. The reports directory contains frozen examples.
- [Evaluation](synthhealth/evaluation.py) compares real, synthetic and combined training data. The combined condition doubles the sample size. The optional classifiers are random forest and XGBoost. Use --track after installing requirements-extra.txt to record a run with MLflow.
- [Tests](tests/) cover schema checks, persistence, seeded sampling, reference metrics, the API and dashboard startup. [CI](.github/workflows/ci.yml) defines lint, pytest and container checks.

~~~bash
python -m pip install -r requirements-neural.txt
python -m synthhealth run --model ctgan --epochs 10 --rows 10000
python -m synthhealth run --model tvae --epochs 10 --rows 10000
~~~

## Limitations and attribution

Source: CDC Diabetes Health Indicators, UCI Machine Learning Repository (2017), [DOI 10.24432/C53919](https://doi.org/10.24432/C53919). Review [dataset attribution and usage terms](https://archive.ics.uci.edu/dataset/891/cdc+diabetes+health+indicators) before sharing derived data. This is a cross-sectional health survey. The project does not process hospital records or make clinical recommendations. It does not establish anonymity or regulatory compliance. No source records, generated row samples or model checkpoints are distributed here. Keep your local artifacts private and load only trusted checkpoints.
