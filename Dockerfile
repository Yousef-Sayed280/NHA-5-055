# Image for the ETL code (main.py, pipeline.py, quality_checks.py).
# Teammates do not need Python installed: Docker builds this image.
FROM python:3.12-slim

# No .pyc files, and print() output appears immediately in logs
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Install libraries first: this layer is cached until requirements.txt changes
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Project code (see .dockerignore for what is left out)
COPY . .

# Never run as root
RUN useradd --create-home etl
USER etl

# Default: staging + warehouse + checks. Override, e.g.: python main.py
CMD ["python", "pipeline.py"]
