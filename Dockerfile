FROM python:3.12-slim
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && useradd --create-home appuser
COPY synthhealth/ ./synthhealth/
COPY dashboard.py .
USER appuser
CMD ["python","-m","uvicorn","synthhealth.api:app","--host","0.0.0.0","--port","8000"]
