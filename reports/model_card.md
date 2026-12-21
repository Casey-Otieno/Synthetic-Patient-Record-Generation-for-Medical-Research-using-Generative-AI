# Model card · Survey synthesis pilot

## Intended task

Compare generators for educational analysis of public, coded health survey data. The unit is one respondent. The joint table contains 21 features and the binary survey label. Age represents ordered groups. ID never enters training. The benchmark estimates performance on this file's split without population weights.

## Training and evaluation

- Training pool 202,944. Stratified sample 10,000. Untouched evaluation rows 50,736. Split and subsampling seed 42. Training seed 42 and sampling seed 43.
- The baseline estimates a latent correlation matrix using normal scores of tied midranks. Empirical quantile mapping returns valid discrete values. Discretization can attenuate associations.
- The neural models use the ctgan package with all fields discrete, CPU training, batches of 500 and 10 epochs. This treatment does not encode ordering for BMI or age. The pilot used no hyperparameter search.
- Logistic regression fits its own scaling on each training source. ROC-AUC and average precision summarize ranking. Recall, precision and F1 use 0.5. The positive class is roughly 14% of respondents.
- Mean total variation is an equally weighted average over columns. Correlation error excludes undefined pairs and reports their count. The BMI KS statistic and Wasserstein distance compare one feature. Invalid outputs or absence of either class stop the benchmark.
- Within-sample duplicate fraction counts every occurrence after the first. Exact matches compare all 22 fields against the training set. Singleton matches restrict that reference to profiles appearing once. Nearest-neighbour distance is the median range-scaled mean absolute distance for up to 500 queries against up to 5,000 training respondents. The same reference is used for synthetic and held-out queries.

## Interpretation and risks

The observed training overlap for the copula was 1.32%, compared with 2.32% for held-out respondents. Profile matches can occur naturally. Low overlap can also indicate unrealistic data. This exercise supplies neither a formal privacy guarantee nor a complete disclosure risk audit. Never use the generator for patient decisions or publish its samples as anonymous medical records.

A single data split, a short neural schedule and a fixed threshold limit generalization. Pilot reports include environment-dependent timings. Before further claims, test multiple seeds, inspect calibration on a validation set, check subgroup recall and repeat on new evaluation data.
