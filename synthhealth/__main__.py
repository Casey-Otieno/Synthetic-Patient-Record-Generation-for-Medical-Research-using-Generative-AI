import argparse
import json
import time
from pathlib import Path

from threadpoolctl import threadpool_limits

from . import data, models
from .evaluation import evaluate


def run(a):
    import importlib.metadata as meta

    train, test = data.split(a.rows)
    print(f"Training on {len(train):,} rows. Test size {len(test):,}.", flush=True)
    start = time.perf_counter()
    model = models.fit(a.model, train, a.seed, a.epochs)
    fit_seconds = time.perf_counter() - start
    start = time.perf_counter()
    fake = models.draw(a.model, model, len(train), a.seed + 1)
    duration = time.perf_counter() - start
    metrics, tv = evaluate(train, fake, test, a.predictor)
    metrics.update(fit_seconds=fit_seconds, rows_per_second=len(train) / duration)
    models.save(a.model, model)
    metrics["model_bytes"] = models.path(a.model).stat().st_size
    params = {
        "model": a.model,
        "predictor": a.predictor,
        "rows": len(train),
        "test_rows": len(test),
        "epochs": a.epochs if a.model != "copula" else 0,
        "seed": a.seed,
        "split_seed": 42,
        "source_sha256": data.SHA,
    }
    libs = ["numpy", "pandas", "scipy", "scikit-learn"]
    if a.model != "copula":
        libs.extend(["ctgan", "torch"])
    if a.predictor == "xgb":
        libs.append("xgboost")
    report = {
        "config": params,
        "versions": {k: meta.version(k) for k in libs},
        "metrics": metrics,
        "total_variation": tv,
    }
    directory = data.OUT / "runs"
    directory.mkdir(exist_ok=True)
    dest = (
        directory
        / f"{a.model}-{a.predictor}-{len(train)}-e{params['epochs']}-s{a.seed}.json"
    )
    dest.write_text(json.dumps(report, indent=2, allow_nan=False), encoding="utf8")
    (data.OUT / f"{a.model}.report.json").write_bytes(dest.read_bytes())
    print(dest)
    for k, v in metrics.items():
        print(f"{k:<30} {v:.5f}" if v is not None else f"{k} undefined")
    if a.track:
        import mlflow

        mlflow.set_tracking_uri("sqlite:///mlflow.db")
        mlflow.set_experiment("synthhealth")
        with mlflow.start_run(run_name=dest.stem):
            mlflow.log_params(params)
            mlflow.log_metrics({k: v for k, v in metrics.items() if v is not None})
            mlflow.log_artifact(str(dest))


def main():
    cli = argparse.ArgumentParser(description="SynthHealth survey benchmark")
    sub = cli.add_subparsers(dest="action", required=True)
    source = sub.add_parser("data")
    source.add_argument("--csv", type=Path)
    sub.add_parser("eda")
    exp = sub.add_parser("run")
    exp.add_argument("--rows", type=int, default=10000, help="0 uses all training rows")
    exp.add_argument("--epochs", type=int, default=10)
    exp.add_argument(
        "--predictor", choices=["logistic", "forest", "xgb"], default="logistic"
    )
    exp.add_argument("--track", action="store_true")
    sample = sub.add_parser("generate")
    sample.add_argument("--count", type=int, default=100)
    for cmd in (exp, sample):
        cmd.add_argument("--model", choices=models.NAMES, default="copula")
        cmd.add_argument("--seed", type=int, default=42)
    a = cli.parse_args()
    if not 0 <= getattr(a, "seed", 0) < 2**32 - 1 or getattr(a, "epochs", 1) < 1:
        cli.error(
            "Choose a non-negative 32-bit seed below 4294967295 and positive epochs."
        )
    if a.action == "data":
        data.download(a.csv)
    elif a.action == "eda":
        from .eda import plot

        plot(data.split(0)[0])
    elif a.action == "run":
        run(a)
    else:
        if not 1 <= a.count <= 100000:
            cli.error("Count must be between 1 and 100000")
        if not models.path(a.model).exists():
            cli.error("Train the selected model first")
        result = models.draw(a.model, models.load(a.model), a.count, a.seed)
        if not data.valid_rows(result).all():
            raise ValueError("Generated rows failed validation")
        dest = data.OUT / f"{a.model}-sample.csv"
        result.to_csv(dest, index=False)
        print(f"{len(result)} rows saved locally at {dest}")


if __name__ == "__main__":
    with threadpool_limits(limits=2):
        main()
