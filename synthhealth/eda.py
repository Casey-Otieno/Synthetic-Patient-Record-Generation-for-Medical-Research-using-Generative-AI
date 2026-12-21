from .data import OUT, Y


def plot(train):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.ticker import PercentFormatter

    OUT.mkdir(exist_ok=True)
    print(
        f"Missing cells {train.isna().sum().sum()} | Repeated profiles {train.duplicated().mean():.2%}"
    )
    print(train[Y].value_counts(normalize=True))
    fig, axes = plt.subplots(1, 3, figsize=(13, 4), layout="constrained")
    fig.suptitle(
        f"CDC health survey   /   Training split only   /   {len(train):,} responses",
        x=0.015,
        ha="left",
        fontweight="bold",
    )
    axes[0].hist(train.BMI, bins=40, color="#17685c")
    axes[0].set(xlabel="BMI", ylabel="Responses", title="BMI distribution")
    for ax, c, title in zip(
        axes[1:], ["Age", "HighBP"], ["Age group code", "Reported high blood pressure"]
    ):
        rates = train.groupby(c)[Y].mean()
        ax.bar(rates.index, rates.values, color="#3058a3")
        ax.set(xlabel=title, title="Positive outcome rate", xticks=rates.index)
        ax.yaxis.set_major_formatter(PercentFormatter(1))
    for ax in axes:
        ax.spines[["top", "right"]].set_visible(False)
    fig.savefig(OUT / "survey.png", dpi=155, bbox_inches="tight")
    plt.close(fig)
    train.describe().T.to_csv(OUT / "summary.csv")
    print(OUT / "survey.png")
