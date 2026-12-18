FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

RUN pip install --no-cache-dir \
    pyarrow>=15.0.0 \
    azure-storage-blob>=12.20.0 \
    azure-identity>=1.17.0 \
    "psycopg[binary]>=3.1.0" \
    pytest>=8.0.0

COPY pyproject.toml README.md ./
COPY sql ./sql
COPY adf ./adf
COPY src ./src
COPY tests ./tests

CMD ["python", "-m", "fleetpulse.cli", "run-all"]
