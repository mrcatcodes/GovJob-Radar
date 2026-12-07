FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 RADAR_BIND=0.0.0.0 RADAR_DATA=/data PLAYWRIGHT_BROWSERS_PATH=/ms-playwright
WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt 'playwright>=1.50,<2' && python -m playwright install --with-deps chromium && rm -rf /var/lib/apt/lists/*
COPY radar.py profile.json sources.json ./
COPY web ./web
EXPOSE 8080
CMD ["python", "radar.py", "serve"]
