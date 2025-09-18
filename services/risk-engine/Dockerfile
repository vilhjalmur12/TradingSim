FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates tzdata curl && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pyproject.toml /app/
COPY src/ /app/src/
RUN pip install --no-cache-dir poetry && poetry config virtualenvs.create false && \
    poetry install --only main --no-interaction --no-ansi

COPY src/ /app/src/
ENV PYTHONPATH=/app/src

EXPOSE 8091
CMD ["python", "-m", "risk_engine.main"]
