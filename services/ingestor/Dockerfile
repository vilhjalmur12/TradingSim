# services/ingestor/Dockerfile
FROM python:3.11-slim


ENV POETRY_VERSION=1.8.3
RUN pip install --no-cache-dir poetry==${POETRY_VERSION}


WORKDIR /app
COPY pyproject.toml poetry.lock* ./
RUN poetry config virtualenvs.create false \
&& poetry install --no-interaction --no-ansi --only main


COPY src ./src
EXPOSE 9108 8088
ENTRYPOINT ["python", "-m", "ingestor.main"]