FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 NIMBUS_DATA_DIR=/data NIMBUS_HOST=0.0.0.0
WORKDIR /app
COPY requirements-docker.txt .
RUN pip install --no-cache-dir -r requirements-docker.txt \
    && mkdir -p /data/thumbnails /data/logs /data/temp_storage \
    && chown -R 10001:10001 /data
COPY app.py .
COPY templates/ templates/
USER 10001:10001
EXPOSE 5000
CMD ["python", "app.py"]
