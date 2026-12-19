FROM python:3.12-slim

WORKDIR /app

# 1. Dependencies first (cached when only code changes)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 2. Simulator
COPY publish_trips.py .

# -u: print each line straight away, so the job's logs show progress while it runs
CMD ["python", "-u", "publish_trips.py"]
