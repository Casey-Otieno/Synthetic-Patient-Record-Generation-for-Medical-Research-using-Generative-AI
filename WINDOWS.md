# SynthHealth on Windows

**Build, test and explain a synthetic health survey project.** Use PowerShell for the commands and VS Code to read and edit Python. Start with sections 1–6. The later exercises add deep learning, experiment tracking, containers and GitHub.

## 1. Install the software

Open Start, type **PowerShell**, and open a regular terminal. Run each line separately. Skip software you already have. The examples assume 64-bit Windows on an Intel or AMD computer.

~~~powershell
winget --version
winget install --id Git.Git -e
winget install --id Microsoft.VisualStudioCode -e
winget install --id astral-sh.uv -e
~~~

Close PowerShell and open it again so the programs are on your PATH.

~~~powershell
git --version
code --version
uv --version
uv python install 3.12
code --install-extension ms-python.python
code --install-extension ms-toolsai.jupyter
~~~

If WinGet is missing, update **App Installer** through Microsoft Store. Alternatives include [Git for Windows](https://git-scm.com/download/win), [VS Code](https://code.visualstudio.com/download) and [uv](https://docs.astral.sh/uv/getting-started/installation/). The uv tool installs Python and manages dependencies. You can skip Anaconda and Docker for the first run.

## 2. Extract into a new workspace

Save **SynthHealth.zip** in Downloads. Use a new folder so an older version cannot get mixed in. The ZIP contains a top-level SynthHealth directory. If you extracted it manually, just open the directory containing requirements.txt in VS Code.

~~~powershell
$work = Join-Path $HOME "Projects\SynthHealth"
if (Test-Path $work) { throw "Folder exists. Choose a new destination." }
Expand-Archive -LiteralPath "$HOME\Downloads\SynthHealth.zip" -DestinationPath "$HOME\Projects"
Set-Location $work
Get-ChildItem -Force
code .
~~~

In VS Code choose **Terminal → New Terminal** and select **PowerShell**. Run the remaining commands from the folder containing dashboard.py. To return in another terminal, run the following.

~~~powershell
Set-Location "$HOME\Projects\SynthHealth"
~~~

**Shortcut.** If you have read quickstart.ps1 and your system allows scripts, running the following command handles sections 3–5 through the first CSV. Skip straight to section 6 afterward. If script execution is blocked, use the manual commands below. No policy change is needed.

~~~powershell
.\quickstart.ps1
~~~

## 3. Create the Python environment

~~~powershell
uv venv --python 3.12 --seed .venv
$py = ".\.venv\Scripts\python.exe"
uv pip install --python $py -r requirements.txt
& $py --version
& $py -m pytest -q
& $py -m ruff check synthhealth tests dashboard.py
~~~

Expect Python 3.12, six passing tests and a clean lint result. The ampersand asks PowerShell to run the executable stored in $py. Recreate this variable in every fresh terminal. You do not have to activate the environment.

In VS Code press **Ctrl+Shift+P**, choose **Python: Select Interpreter**, then select the .venv interpreter. If it is missing, choose **Enter interpreter path** and browse to .venv\Scripts\python.exe.

## 4. Download and understand the survey

~~~powershell
$py = ".\.venv\Scripts\python.exe"
& $py -m synthhealth data
& $py -m synthhealth eda
Invoke-Item .\artifacts\survey.png
Import-Csv .\artifacts\summary.csv | Select-Object -First 5
~~~

The source is the [CDC Diabetes Health Indicators survey, UCI 891](https://doi.org/10.24432/C53919). The loader verifies the exact source file, checks field domains and removes the respondent ID. It reserves 50,736 of 253,680 rows for evaluation. The figure uses only the 202,944 training respondents. Age is a group code. The binary target is a recorded survey response.

If the network times out, download the [original CSV](https://archive.ics.uci.edu/static/public/891/data.csv) to Downloads as data.csv. Keep the bytes unchanged. Excel can rewrite the file.

~~~powershell
& $py -m synthhealth data --csv "$HOME\Downloads\data.csv"
& $py -m synthhealth eda
~~~

**Read the code.** Open synthhealth/data.py. Trace download(), valid_rows() and split(). In synthhealth/eda.py identify which line computes positive outcome rates. Explain why repeated profiles can be different people.

## 5. Train and evaluate the baseline

~~~powershell
$py = ".\.venv\Scripts\python.exe"
& $py -m synthhealth run --model copula --rows 10000 --seed 42
& $py -m synthhealth generate --model copula --count 100 --seed 43
(Import-Csv .\artifacts\copula-sample.csv).Count
$r = Get-Content .\artifacts\copula.report.json -Raw | ConvertFrom-Json
$r.metrics | Format-List
~~~

The count should be 100. The benchmark internally generated 10,000 rows for the evaluation. The separate 100-row CSV is for inspecting the schema. The baseline turns ranks into correlated Gaussian variables and maps generated values back to observed categories. It approximates relationships between discrete features.

**Read the code.** In synthhealth/models.py follow fit() and draw(). In synthhealth/evaluation.py, observe how the target is excluded from the classifier features. The generator learns the joint distribution, including the target. The classifier predicts the target from the other 21 fields.

**First result to explain.** The included baseline run achieved ROC-AUC of 0.8178 with real training data and 0.8138 with synthetic training data. Positive-class recall fell from 15.6% to 2.9% at a 0.5 threshold. Similar ranking quality did not preserve this decision rule. Check calibration and threshold selection on a validation split before claiming practical utility.

## 6. Open the dashboard and test the API

In the first PowerShell terminal, keep this process running.

~~~powershell
.\.venv\Scripts\python.exe -m streamlit run dashboard.py --server.address 127.0.0.1
~~~

Open [the dashboard](http://127.0.0.1:8501). Go to **Generator**, select copula, request 20 rows and click **Generate sample**. Look at the **Fidelity** and **Overlap** tabs. The experiment selector controls reports. Generation uses the latest local model for each model name.

In a second VS Code terminal, start the API.

~~~powershell
Set-Location "$HOME\Projects\SynthHealth"
.\.venv\Scripts\python.exe -m uvicorn synthhealth.api:app --host 127.0.0.1 --port 8000
~~~

Open [the interactive API documentation](http://127.0.0.1:8000/docs). In a third PowerShell terminal, test the service.

~~~powershell
$base = "http://127.0.0.1:8000"
Invoke-RestMethod "$base/health"
Invoke-RestMethod "$base/models"
Invoke-RestMethod "$base/model-info"
Invoke-RestMethod "$base/metrics"
$body = @{model="copula"; num_records=5; random_seed=42} | ConvertTo-Json
$result = Invoke-RestMethod -Method Post -Uri "$base/generate" -ContentType "application/json" -Body $body
$result.records.Count
$result.records | Format-Table BMI, Age, HighBP, Diabetes_binary
~~~

Expect ready=True and five records. The HTTP endpoint serves the JSON copula model only and accepts 1–1,000 rows. Run CTGAN and TVAE through the CLI or local dashboard. Press **Ctrl+C** in each server terminal to stop it before trying Docker.

## 7. Train CTGAN and TVAE

Use the project terminal. PyTorch needs a larger download. These commands use a CPU wheel on 64-bit Windows. A GPU is optional for future experiments. The supplied code runs on the CPU.

~~~powershell
$py = ".\.venv\Scripts\python.exe"
uv pip install --python $py "torch==2.8.0" --index-url https://download.pytorch.org/whl/cpu
uv pip install --python $py -r requirements-neural.txt
& $py -c "import torch, ctgan; print(torch.__version__, ctgan.__version__)"
& $py -m synthhealth run --model ctgan --rows 10000 --epochs 10 --seed 42
& $py -m synthhealth run --model tvae --rows 10000 --epochs 10 --seed 42
& $py -m synthhealth generate --model ctgan --count 100 --seed 43
& $py -m synthhealth generate --model tvae --count 100 --seed 43
~~~

Treat ten epochs as a pilot. The model adapters treat all 22 fields as discrete, including integer BMI and health-day counts. This preserves category codes but ignores some ordering. Try a different encoding in a separate experiment. Only load trusted checkpoints you trained yourself. Keep .pkl files out of Git. If a model produces one outcome class, the evaluation stops so you can diagnose it.

Compare results from matching experiments.

~~~powershell
Get-ChildItem .\artifacts\runs\*.json | ForEach-Object {
    $r = Get-Content $_.FullName -Raw | ConvertFrom-Json
    [pscustomobject]@{
        Model = $r.config.model
        Classifier = $r.config.predictor
        N = $r.config.rows
        Seed = $r.config.seed
        Epochs = $r.config.epochs
        AUC = [math]::Round($r.metrics.synthetic_roc_auc,4)
        Recall = [math]::Round($r.metrics.synthetic_recall,4)
        TV = [math]::Round($r.metrics.mean_total_variation,4)
    }
} | Format-Table
~~~

Seed 42 fixes the split and training subset. The --seed argument controls generation and neural training. Identical settings overwrite the same report. Different settings produce separate JSON files. Each model name keeps only its latest checkpoint.

## 8. Explore the notebook and track experiments

~~~powershell
$py = ".\.venv\Scripts\python.exe"
uv pip install --python $py -r requirements-extra.txt
code .\notebooks\01_survey_and_synthesis.ipynb
~~~

Choose **Select Kernel → Python Environments → .venv**, then **Run All**. The notebook compares original and synthetic distributions, a correlation difference heatmap and the saved runs. Write two interpretations in your own words. Clear outputs before committing if they contain respondent-level information.

Run a random forest and XGBoost as downstream classifiers. These commands fit the generator again. To compare generators fairly, use matching predictors and row counts.

~~~powershell
& $py -m synthhealth run --model copula --rows 10000 --predictor forest --track
& $py -m synthhealth run --model copula --rows 10000 --predictor xgb --track
& $py -m mlflow server --backend-store-uri sqlite:///mlflow.db --host 127.0.0.1 --port 5000
~~~

Open [MLflow](http://127.0.0.1:5000) and select **synthhealth**. Only runs made with --track appear. Stop the server with Ctrl+C. For repeat experiments, run the loop after installing the neural and extra packages.

~~~powershell
foreach ($seed in 42, 43, 44) {
    foreach ($model in "copula", "ctgan", "tvae") {
        & $py -m synthhealth run --model $model --rows 10000 --seed $seed --epochs 10 --track
        if ($LASTEXITCODE -ne 0) { throw "Failed at $model seed $seed" }
    }
}
~~~

These runs measure variation from generation and training on a fixed split. For tuning, carve validation data out of the training partition, freeze the settings and then evaluate on a fresh holdout. Avoid tuning against the benchmark test set.

## 9. Run Docker locally

Optional. Install [Docker Desktop](https://docs.docker.com/desktop/setup/install/windows-install/) if your PC supports its Windows prerequisites. Open Docker Desktop, select Linux containers, and wait for the engine to start. Run sections 4 and 5 first. Stop the local servers from section 6.

~~~powershell
docker version
docker compose version
docker compose config
docker compose up --build -d
docker compose ps
docker compose logs --tail 30
Invoke-RestMethod "http://127.0.0.1:8000/health"
~~~

Open the dashboard and API URLs from section 6. Docker reads the local artifacts directory as read-only. The image includes the CPU baseline and can display saved neural reports. If Docker reports a named pipe error, check that Docker Desktop is open and docker version shows a Server section. You can continue with section 6 while Docker is unavailable.

~~~powershell
docker compose down
~~~

## 10. Integrate with the existing GitHub repository

Use a new clone and a feature branch. The starter directory stays separate. These commands assume the original two-file repository. If the clone has changed, inspect the files before copying anything.

~~~powershell
$src = "$HOME\Projects\SynthHealth"
Set-Location "$HOME\Projects"
git clone https://github.com/Casey-Otieno/Synthetic-Patient-Record-Generation-for-Medical-Research-using-Generative-AI.git SynthHealthReview
Set-Location .\SynthHealthReview
git status --short
git ls-files
git switch -c feature/synthhealth-benchmark
~~~

If the clone command fails, stop before proceeding. When the tree contains only README.md and code.py, archive both originals. Moving code.py also prevents it from shadowing Python's standard code module.

~~~powershell
New-Item -ItemType Directory -Path legacy
git mv code.py legacy/prototype.py
git mv README.md legacy/original-README.md
$items = @("synthhealth","tests","notebooks","reports",".github",".gitignore",".dockerignore","Dockerfile","compose.yaml","Makefile","dashboard.py","quickstart.ps1","requirements.txt","requirements-neural.txt","requirements-extra.txt","README.md","WINDOWS.md")
foreach ($item in $items) {
    Copy-Item -LiteralPath (Join-Path $src $item) -Destination . -Recurse
}
& "$src\.venv\Scripts\python.exe" -m pytest -q
git add -- .github .gitignore .dockerignore Dockerfile compose.yaml Makefile synthhealth dashboard.py notebooks tests reports quickstart.ps1 requirements*.txt README.md WINDOWS.md
git diff --cached --stat
git status --short
~~~

Check that your staged files exclude .venv, data, artifacts, credentials and checkpoints. Check the README against your own results and adjust it before publishing. The following commands create a commit and publish the feature branch. Run them only once you want the branch on GitHub.

~~~powershell
git commit -m "Build reproducible synthetic health survey benchmark and local demo"
git push -u origin feature/synthhealth-benchmark
~~~

In GitHub open a pull request, inspect the Actions checks and review the diff before merging. Update the repository description to match the benchmark. Record a one-minute demo showing the dashboard, one API request and one honest limitation. Keep any AWS deployment separate until you have planned authentication, costs and data release controls.

## 11. What to explain in an interview

- **Question.** Can a model trained on generated survey rows preserve useful patterns on unseen respondents?
- **Design.** Hold out respondents before fitting anything. Compare the same classifier trained on real, synthetic and combined samples.
- **Evidence.** Quote the actual ROC-AUC, recall and profile overlap from your saved report. Distinguish model ranking from performance at a fixed threshold.
- **Limits.** A public survey cannot establish clinical utility. The overlap checks are exploratory. Neither anonymity nor regulatory compliance is established.
- **Next experiment.** Use validation data to assess probability calibration, then compare performance across age groups and repeat across splits.


## 12. Troubleshooting

- **No module named synthhealth** usually means the terminal is in the wrong directory. Use Get-Location and check that Get-ChildItem lists both dashboard.py and a synthhealth subfolder.
- **No module named streamlit** means your interpreter cannot see the installation. Re-run section 3's dependency command using the full .venv interpreter path.
- **The .ps1 file is blocked** by your execution policy. Use the individual commands from sections 3–5.
- **An address is already in use** usually means an earlier service is still running. Stop it with Ctrl+C or select another port and update the corresponding URL.
- **A model produces near-constant rows.** Inspect duplicate_fraction and undefined_pairs in the report. In the supplied TVAE pilot, 95.99% of samples repeated a previously generated profile. Treat this as a failure to investigate. Check per-column category coverage, epoch count and encoding before increasing the scale.
- **The GitHub clone asks for authentication.** Use your local Git credential manager and your own account. Never put a token in the code or README.
