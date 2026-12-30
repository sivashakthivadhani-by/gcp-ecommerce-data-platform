FROM python:3.12-slim

WORKDIR /app
COPY customer-deletion/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY common/platformlib ./platformlib
COPY customer-deletion/*.py ./

RUN useradd --system --uid 10001 app
USER app

ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "main.py"]
