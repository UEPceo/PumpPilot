FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY collector/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY collector ./collector
RUN mkdir -p /output && chown 10001:10001 /output
USER 10001:10001
# Compose replaces CMD, but not this entrypoint. Migrations therefore run
# before the API, collector, backfill, or one-shot migrate command.
ENTRYPOINT ["python", "-m", "collector.runtime_entry"]
CMD ["python", "-m", "collector.worker"]
