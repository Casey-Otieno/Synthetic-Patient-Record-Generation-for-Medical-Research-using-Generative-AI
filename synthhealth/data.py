"""UCI 891. The unit of observation is a survey respondent."""

import hashlib
from http.client import IncompleteRead
from pathlib import Path
from urllib.request import urlopen

import pandas as pd
from sklearn.model_selection import train_test_split

SOURCE = "https://archive.ics.uci.edu/static/public/891/data.csv"
SHA = "9f71fda9d4ae5f4878c99b9233b6a16accfa9a17c194116a6b78100540934964"
ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "survey.csv"
OUT = ROOT / "artifacts"
Y = "Diabetes_binary"
COLUMNS = (
    Y + " HighBP HighChol CholCheck BMI Smoker Stroke HeartDiseaseorAttack "
    "PhysActivity Fruits Veggies HvyAlcoholConsump AnyHealthcare NoDocbcCost "
    "GenHlth MentHlth PhysHlth DiffWalk Sex Age Education Income"
).split()
LIMITS = dict.fromkeys(COLUMNS, (0, 1))
LIMITS.update(
    BMI=(12, 98),
    GenHlth=(1, 5),
    MentHlth=(0, 30),
    PhysHlth=(0, 30),
    Age=(1, 13),
    Education=(1, 6),
    Income=(1, 8),
)


def valid_rows(d):
    if list(d.columns) != COLUMNS:
        raise ValueError("Expected the 22 survey columns in source order, with no ID")
    valid = pd.Series(True, index=d.index)
    for c, (lo, hi) in LIMITS.items():
        valid &= d[c].between(lo, hi) & d[c].mod(1).eq(0)
    return valid.fillna(False)


def download(local=None):
    RAW.parent.mkdir(exist_ok=True)
    if local:
        payload = Path(local).read_bytes()
    elif RAW.exists():
        payload = RAW.read_bytes()
    else:
        for i in range(3):
            try:
                with urlopen(SOURCE, timeout=45) as r:
                    payload = r.read()
                break
            except (OSError, IncompleteRead) as err:
                if i == 2:
                    raise SystemExit(
                        f"Save {SOURCE} locally, then use data --csv PATH"
                    ) from err
    if hashlib.sha256(payload).hexdigest() != SHA:
        raise ValueError(
            "Unexpected file version. Check the UCI 891 data.csv download before proceeding."
        )
    if local or not RAW.exists():
        RAW.write_bytes(payload)
    print(f"Verified {RAW}")


def split(rows=10000):
    if not RAW.exists():
        raise SystemExit("Run python -m synthhealth data first")
    download()
    df = pd.read_csv(RAW)
    ids = df.pop("ID")
    if (
        len(df) != 253680
        or not ids.is_unique
        or ids.isna().any()
        or not valid_rows(df).all()
    ):
        raise ValueError("Invalid survey input")
    train, test = train_test_split(df, test_size=0.2, stratify=df[Y], random_state=42)
    if rows and rows != len(train):
        if not 500 <= rows < len(train):
            raise ValueError(
                f"Use 500 to {len(train)} rows, or 0 for the full training split."
            )
        train, _ = train_test_split(
            train, train_size=rows, stratify=train[Y], random_state=42
        )
    return train.reset_index(drop=True), test.reset_index(drop=True)
