FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    DATA_DIR=/data

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# seed.py is stdlib-only; server.py is the fault-injecting HTTP source.
COPY seed.py server.py ./

EXPOSE 8081

# Seed deterministic demo data on first start (no-op when manifest exists),
# then serve.  OBJECT_SIZE / STRIPE_DATA_BYTES come from compose environment.
# Repair write-back replaces slice files inside the ./data bind mount via
# atomic temp-file + rename (see server.py).
CMD ["sh", "-c", "python seed.py --data-dir \"$DATA_DIR\" --object-id \"${OBJECT_ID:-demo-archive-001}\" --size \"${OBJECT_SIZE:-180000}\" --stripe-data-bytes \"${STRIPE_DATA_BYTES:-65536}\" && exec uvicorn server:app --host 0.0.0.0 --port 8081"]
