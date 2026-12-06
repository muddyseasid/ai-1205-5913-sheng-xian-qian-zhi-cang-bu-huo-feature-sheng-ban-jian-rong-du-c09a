FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    REPLEN_DB_PATH=/app/var/darkstore_feats.db \
    REPLEN_PORT=8000

WORKDIR /app

COPY pyproject.toml requirements.txt README.md ./
COPY configs ./configs
COPY sample_data ./sample_data
COPY src ./src
COPY docs ./docs
COPY tests ./tests

RUN mkdir -p /app/var /app/exports

EXPOSE 8000

CMD ["python", "-m", "darkstore_replen_feats.server"]
