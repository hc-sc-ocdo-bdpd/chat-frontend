FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 APP_DATA_DIR=/app/data PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app
COPY requirements.txt .
# The release carries both supported Linux architectures. Leave wheels out of the image.
RUN --network=none --mount=type=bind,source=vendor/wheels,target=/wheels,readonly \
    (cd /wheels && sha256sum --check --strict --quiet SHA256SUMS) && \
    python -m pip install --no-cache-dir --no-index --find-links=/wheels --only-binary=:all: -r requirements.txt && \
    python -m pip check
COPY app/ app/
COPY config/ config/
COPY vendor/ui/ vendor/ui/
EXPOSE 8000
HEALTHCHECK --interval=30s --start-period=5s --timeout=5s CMD python -c "from urllib.request import urlopen; urlopen('http://127.0.0.1:8000/api/health',timeout=3)"
CMD ["python","-m","uvicorn","app.main:app","--host","0.0.0.0","--port","8000","--no-access-log","--timeout-graceful-shutdown","8"]
