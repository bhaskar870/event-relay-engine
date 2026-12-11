FROM python:3.12-slim

# Install libpq runtime library so psycopg connects cleanly on Linux
RUN apt-get update \
    && apt-get install -y --no-install-recommends libpq5 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Install Python dependencies first to leverage Docker layer caching
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application source files and frontend dashboard
COPY main.py worker.py receiver.py schema.sql ./
COPY static/ ./static/

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]