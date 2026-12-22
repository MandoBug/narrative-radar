FROM python:3.14-slim
WORKDIR /app

# Installed before the code is copied, so a code change does not reinstall everything.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY *.py ./

# Print logs right away instead of holding them back.
ENV PYTHONUNBUFFERED=1
USER nobody

# Stop the scripts the same way Ctrl + C does, so they can finish cleanly.
STOPSIGNAL SIGINT
