FROM python:3.12-slim@sha256:d348349087e79cfc52b4a3eda389c62ff9cee8f71f01cafb9e0f4e3e7eb70c14
LABEL org.opencontainers.image.version="0.1.0"
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 HOME=/tmp
WORKDIR /app
COPY *.whl /tmp/
RUN command -v openssl && python -m pip install --no-index --no-cache-dir /tmp/*.whl && mkdir -p /data /run/acc && chown 10001:10001 /data /run/acc
COPY --chown=10001:10001 *.py gateway acceleratord /app/
USER 10001:10001
ENTRYPOINT ["python","start.py"]
