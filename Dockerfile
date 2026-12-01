FROM python:3.11-slim

ENV HOME=/home/app \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

WORKDIR /app

RUN groupadd --system --gid 10001 app \
    && useradd --system --uid 10001 --gid app --create-home --home-dir /home/app app \
    && mkdir -p /data/input /home/app/.file_compare/jobs \
    && chown -R app:app /data/input /home/app

COPY pyproject.toml ./
COPY src ./src

RUN python -m pip install --no-cache-dir .

USER app

VOLUME ["/data/input", "/home/app/.file_compare/jobs"]
EXPOSE 8501

CMD ["streamlit", "run", "src/ui/app.py", "--server.address=0.0.0.0", "--server.port=8501"]
