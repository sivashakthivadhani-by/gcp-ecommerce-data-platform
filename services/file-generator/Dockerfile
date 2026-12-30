FROM python:3.12-slim

WORKDIR /app
COPY file-generator/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY common/ .
COPY file-generator/*.py ./

RUN useradd --system --uid 10001 app
USER app

ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "main.py"]
CMD ["tick"]
