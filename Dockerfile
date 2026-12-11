# Text-to-SQL agent API (Phase C). Spec: docs/api_docker_spec.md.
# Keys are never copied in: pass ANTHROPIC_API_KEY with -e and mount the BigQuery key file
# read-only at run time (see README, "Agent API (Phase C)").
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN useradd --create-home --uid 10001 app
WORKDIR /app

COPY requirements-api.txt .
RUN pip install -r requirements-api.txt

# Only the code the app needs.
COPY text_to_sql/api.py text_to_sql/run_agent.py text_to_sql/run_eval.py \
     text_to_sql/eval_set.json text_to_sql/
RUN mkdir -p text_to_sql/logs && chown app:app text_to_sql/logs

ARG GIT_SHA=dev
ENV GIT_SHA=${GIT_SHA}

USER app
EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=4)"

CMD ["uvicorn", "text_to_sql.api:app", "--host", "0.0.0.0", "--port", "8000"]
