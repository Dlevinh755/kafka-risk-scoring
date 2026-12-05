# One image for both the producer and the scorer: they differ only in the command.
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Dependencies first, so editing code does not reinstall them.
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY src ./src
COPY models ./models
COPY data ./data

# The container runs as a non-root user chosen by docker-compose.yml (so files written to ./output belong to
# the person who ran `make run`), and needs somewhere writable inside the image when it is run on its own.
RUN mkdir -p /app/output && chmod 777 /app/output

CMD ["python", "-m", "src.scorer"]
