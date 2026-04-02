FROM python:3.11-slim

WORKDIR /app

# Install dependencies
COPY src/precog/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# Copy source (need parent src/ for package imports)
COPY src/__init__.py /app/src/__init__.py
COPY src/precog/ /app/src/precog/

# Create data dir (signal DBs optional — /api/viral works without them)
RUN mkdir -p /app/data/precog /app/dashboard/static

ENV PRECOG_DATA_DIR=/app/data/precog

EXPOSE 9000

CMD uvicorn src.precog.api_server:app --host 0.0.0.0 --port ${PORT:-9000} --workers 1
