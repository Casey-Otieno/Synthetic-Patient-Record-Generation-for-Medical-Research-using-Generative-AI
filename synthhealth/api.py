"""Local demo. Only the JSON baseline is served over HTTP."""

import json
import logging
from typing import Literal

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, ConfigDict, Field

from . import data, models

app = FastAPI(
    title="SynthHealth",
    version="1.0.0",
    description="Educational survey simulator. No clinical use.",
)
log = logging.getLogger("uvicorn.error")


class Request(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    model: Literal["copula"] = "copula"
    num_records: int = Field(default=10, ge=1, le=1000)
    random_seed: int = Field(default=42, ge=0, le=2**32 - 1)


@app.get("/health")
def health():
    return {"status": "ok", "ready": models.path("copula").is_file()}


@app.get("/models")
def available():
    return {"models": ["copula"] if health()["ready"] else []}


def report():
    source = data.OUT / "copula.report.json"
    if not source.exists():
        raise HTTPException(503, "Run the copula benchmark first.")
    return json.loads(source.read_text(encoding="utf8"))


@app.get("/model-info")
def info():
    return {
        k: v for k, v in report().items() if k != "metrics" and k != "total_variation"
    }


@app.get("/metrics")
def metrics():
    return report()["metrics"]


@app.post("/generate")
def generate(body: Request):
    if not health()["ready"]:
        raise HTTPException(503, "Run the copula benchmark first.")
    df = models.draw(
        body.model, models.load(body.model), body.num_records, body.random_seed
    )
    if not data.valid_rows(df).all():
        raise HTTPException(500, "Generated record failed schema checks.")
    log.info("generated model=%s count=%s", body.model, len(df))
    return {"model": body.model, "records": df.to_dict("records")}
