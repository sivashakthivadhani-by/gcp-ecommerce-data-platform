FROM python:3.12-slim

WORKDIR /app
COPY pii-lookup/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY common/platformlib ./platformlib
COPY pii-lookup/*.py ./

RUN useradd --system --uid 10001 app
USER app

ENV PYTHONUNBUFFERED=1
CMD ["sh", "-c", "exec uvicorn app:app --host 0.0.0.0 --port ${PORT:-8080} --no-access-log"]
