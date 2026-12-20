# Container image for the lakehouse CLI. See docs/docker.md.
#
#   docker build -t illinois-open-data-lakehouse .
#   docker run --rm -v lakehouse-data:/app/data illinois-open-data-lakehouse run --fixtures
#
# The package is installed in editable mode from /app because the code finds config/,
# seeds/ and tests/fixtures/ relative to the source tree; the working directory /app
# makes the default database data/lakehouse.duckdb land in the /app/data volume.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Dependencies and code first, so data-only changes below reuse this layer.
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN pip install -e .

# Runtime files the CLI reads: source config, reference seeds, offline fixtures.
COPY config ./config
COPY seeds ./seeds
COPY tests/fixtures ./tests/fixtures

# Run as an unprivileged user; only the data directory is writable.
RUN useradd --create-home --uid 1000 lakehouse \
    && mkdir -p /app/data \
    && chown lakehouse:lakehouse /app/data
USER lakehouse

VOLUME ["/app/data"]
ENTRYPOINT ["lakehouse"]
CMD ["run", "--fixtures"]
