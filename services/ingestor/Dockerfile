FROM python:3.11-slim

ENV POETRY_VERSION=1.8.3 \
    PYTHONUNBUFFERED=1 \
    TZ=Etc/UTC \
    PIP_DEFAULT_TIMEOUT=120 \
    POETRY_HTTP_TIMEOUT=120 \
    POETRY_VIRTUALENVS_CREATE=false \
    PYTHONPATH=/app/src

RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates curl tzdata && \
    rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir poetry==${POETRY_VERSION}

WORKDIR /app
COPY pyproject.toml poetry.lock* ./

# ✅ Key changes:
# - use `--without dev` instead of `--only main`
# - add `--no-root`
RUN poetry install --no-interaction --no-ansi --without dev --no-root

COPY src ./src
EXPOSE 9108 8088
ENTRYPOINT ["python", "-m", "ingestor.main"]
