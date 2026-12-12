FROM python:3.11-slim-bookworm

# The service uses only the Python standard library (http.server,
# xml.parsers.expat, sqlite3), so no pip dependencies are required.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    HOST=0.0.0.0 \
    PORT=8080 \
    RADIO_CONFIG=/app/config.json \
    RADIO_SPOOL_DIR=/app/data

WORKDIR /app

COPY radio_play ./radio_play
COPY config.json ./config.json

RUN mkdir -p /app/data

EXPOSE 8080

HEALTHCHECK --interval=5s --timeout=3s --start-period=2s --retries=10 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=2).status == 200 else 1)"

# The image contains only this project's code; the XML script is data and is
# never imported, so a normal `-m` launch is safe and resolves the package.
CMD ["python", "-m", "radio_play.server"]
