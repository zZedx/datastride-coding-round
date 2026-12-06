# syntax=docker/dockerfile:1
FROM python:3.12-slim AS runtime
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app
RUN useradd --create-home --uid 10001 app
COPY requirements.txt ./
RUN pip install -r requirements.txt
COPY pyproject.toml ./
COPY scheduler ./scheduler
COPY scripts ./scripts
USER app
EXPOSE 8000
CMD ["uvicorn", "scheduler.api.main:app", "--host", "0.0.0.0", "--port", "8000"]

FROM runtime AS test
USER root
# libfaketime: run a worker with a skewed wall clock in the clock-skew test.
RUN apt-get update && apt-get install -y --no-install-recommends faketime && rm -rf /var/lib/apt/lists/*
COPY requirements-dev.txt ./
RUN pip install -r requirements-dev.txt
COPY tests ./tests
USER app
CMD ["pytest", "-q"]
