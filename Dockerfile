FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HOST=0.0.0.0 \
    TOMATO_DB=/data/tomato.sqlite3

WORKDIR /app
COPY server.py openapi.json ./

CMD ["python", "server.py"]
