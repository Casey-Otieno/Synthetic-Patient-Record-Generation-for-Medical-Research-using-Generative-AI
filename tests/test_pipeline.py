import numpy as np
import pandas as pd
import pytest
from fastapi.testclient import TestClient

from synthhealth import data, evaluation, models
from synthhealth.api import app


@pytest.fixture
def survey():
    rng = np.random.default_rng(89)
    return pd.DataFrame(
        {k: rng.integers(lo, hi + 1, 600) for k, (lo, hi) in data.LIMITS.items()}
    )


def test_validation(survey):
    assert data.valid_rows(survey).all()
    survey.loc[0, "Age"] = 14
    survey.loc[1, "BMI"] = np.nan
    assert (~data.valid_rows(survey)).sum() == 2
    with pytest.raises(ValueError):
        data.valid_rows(survey.assign(ID=1))


def test_deterministic_and_persisted(survey, tmp_path, monkeypatch):
    monkeypatch.setattr(models, "OUT", tmp_path)
    m = models.fit("copula", survey, 42, 1)
    models.save("copula", m)
    a = models.draw("copula", m, 100, 55)
    b = models.draw("copula", models.load("copula"), 100, 55)
    pd.testing.assert_frame_equal(a, b)
    assert data.valid_rows(a).all() and len(a) == 100
    assert not a.equals(models.draw("copula", m, 100, 56))


def test_reference_scores(survey):
    train = survey.iloc[:450]
    scores, tv = evaluation.evaluate(train, train.copy(), survey.iloc[450:])
    assert max(tv.values()) == 0
    assert scores["synthetic_match"] == 1 and scores["auc_gap"] == 0


def test_api(tmp_path, monkeypatch, survey):
    monkeypatch.setattr(models, "OUT", tmp_path)
    monkeypatch.setattr(data, "OUT", tmp_path)
    with TestClient(app) as client:
        assert not client.get("/health").json()["ready"]
        assert client.post("/generate", json={}).status_code == 503
        assert client.get("/metrics").status_code == 503
        models.save("copula", models.fit("copula", survey, 42, 1))
        assert client.get("/models").json()["models"] == ["copula"]
        for bad in [
            {"num_records": 0},
            {"num_records": 1001},
            {"model": "other"},
            {"filename": "x"},
        ]:
            assert client.post("/generate", json=bad).status_code == 422
        sample = client.post("/generate", json={"num_records": 5}).json()["records"]
        assert len(sample) == 5 and data.valid_rows(pd.DataFrame(sample)).all()


def test_bad_file(tmp_path, monkeypatch):
    monkeypatch.setattr(data, "RAW", tmp_path / "cache.csv")
    bad = tmp_path / "bad.csv"
    bad.write_text("bad", encoding="utf-8")
    with pytest.raises(ValueError, match="Unexpected"):
        data.download(bad)
    assert not data.RAW.exists()
