FROM python:3.12-slim AS proto-build
WORKDIR /app
COPY collector/requirements-grpc-build.txt ./requirements-grpc-build.txt
RUN pip install --no-cache-dir -r requirements-grpc-build.txt
COPY collector/__init__.py ./collector/__init__.py
COPY collector/generate_yellowstone_proto.py ./collector/generate_yellowstone_proto.py
COPY collector/yellowstone_proto ./collector/yellowstone_proto
RUN python -m collector.generate_yellowstone_proto

FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY collector/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY collector ./collector
COPY --from=proto-build /app/collector/yellowstone_generated ./collector/yellowstone_generated
RUN mkdir -p /output && chown 10001:10001 /output
USER 10001:10001
# Compose replaces CMD, but not this entrypoint. Migrations therefore run
# before the API, collector, backfill, or one-shot migrate command.
ENTRYPOINT ["python", "-m", "collector.runtime_entry"]
CMD ["python", "-m", "collector.worker"]
