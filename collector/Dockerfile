FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY collector/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY collector ./collector
RUN mkdir -p /output && chown 10001:10001 /output
USER 10001:10001
CMD ["sh", "-c", "python -m collector.migrate && python -m collector.worker"]
