.PHONY: install data eda train generate test serve dashboard
install:
	python -m pip install -r requirements.txt
data:
	python -m synthhealth data
eda:
	python -m synthhealth eda
train:
	python -m synthhealth run
generate:
	python -m synthhealth generate
test:
	python -m pytest -q
serve:
	python -m uvicorn synthhealth.api:app --port 8000
dashboard:
	python -m streamlit run dashboard.py --server.address 127.0.0.1
