"""Small CPU baseline plus optional CTGAN and TVAE adapters."""

import json

import numpy as np
import pandas as pd
from scipy.special import ndtr, ndtri

from .data import COLUMNS, OUT

NAMES = ("copula", "ctgan", "tvae")


def path(name):
    if name not in NAMES:
        raise ValueError("Unknown model")
    return OUT / (name + (".json" if name == "copula" else ".pkl"))


def fit(name, train, seed, epochs):
    if name == "copula":
        # Rank-based approximation for discrete columns. Ties get the same midrank.
        latent = ndtri((train.rank().to_numpy() - 0.5) / len(train))
        corr = pd.DataFrame(latent).corr().fillna(0).to_numpy(copy=True)
        np.fill_diagonal(corr, 1)
        marginals = {}
        for c in COLUMNS:
            freq = train[c].value_counts(normalize=True).sort_index()
            marginals[c] = [freq.index.tolist(), freq.cumsum().tolist()]
        return {"corr": corr.tolist(), "marginals": marginals}
    import torch
    from ctgan import CTGAN, TVAE

    torch.set_num_threads(2)
    torch.manual_seed(seed)
    cls = {"ctgan": CTGAN, "tvae": TVAE}[name]
    model = cls(epochs=epochs, batch_size=500, verbose=True, enable_gpu=False)
    model.set_random_state(seed)
    # Treat all finite category codes as discrete so samples stay in the observed domain.
    model.fit(train, discrete_columns=COLUMNS)
    return model


def draw(name, model, n, seed):
    if name == "copula":
        rng = np.random.default_rng(seed)
        z = rng.multivariate_normal(np.zeros(len(COLUMNS)), model["corr"], size=n)
        samples = {}
        for j, c in enumerate(COLUMNS):
            values, cdf = model["marginals"][c]
            ids = np.searchsorted(cdf, ndtr(z[:, j]))
            samples[c] = np.take(values, ids, mode="clip")
        return pd.DataFrame(samples)
    model.set_random_state(seed)
    return model.sample(n)[COLUMNS]


def save(name, model):
    dest = path(name)
    dest.parent.mkdir(parents=True, exist_ok=True)
    if name == "copula":
        dest.write_text(json.dumps(model, allow_nan=False), encoding="utf8")
    else:
        model.save(str(dest))


def load(name):
    dest = path(name)
    if name == "copula":
        return json.loads(dest.read_text(encoding="utf8"))
    # Use only locally trained, trusted checkpoints.
    from ctgan import CTGAN, TVAE

    return {"ctgan": CTGAN, "tvae": TVAE}[name].load(str(dest))
