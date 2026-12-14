# Small official Python base. "slim" drops compilers and docs we don't need at runtime.
FROM python:3.13-slim

# No .pyc files in the image; logs go straight to stdout (Docker collects stdout).
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Dependencies first: this layer is rebuilt only when requirements.txt changes,
# not on every code change.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Create the non-root user BEFORE copying code, so this layer is also cached
# and does not rerun on every code change.
RUN useradd --create-home --uid 10001 app

# Then the code. Only the package, never tests, scripts or local files.
COPY gateway/ gateway/

# Never run as root inside the container.
USER app

EXPOSE 8000

# Docker marks the container unhealthy if /healthz stops answering.
HEALTHCHECK --interval=30s --timeout=3s --start-period=10s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=2)"

# ONE worker on purpose: limiters, breakers, cache and admission counts live in this process.
# Two workers would mean two sets of counters, each allowing the full limit.
CMD ["uvicorn", "gateway.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
