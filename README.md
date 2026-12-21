# narrative-radar

Tracks how brands and public figures are talked about on Bluesky, in real time.

Work in progress. Right now it reads every public post from Jetstream, Bluesky's live stream, and sends it to Redpanda.

## Files

- `jetstream.py` reads live posts and reconnects without losing any
- `ingest.py` sends each post to Redpanda
- `docker-compose.yml` runs Redpanda

## Run it

```bash
docker compose up -d
docker compose exec redpanda rpk topic create posts -p 3 -c retention.ms=259200000
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python ingest.py
```

## Numbers so far

Measured on an HP ProDesk mini PC (i5-6500T, 16GB RAM), Dec 21 2026.

| Metric | Result |
|---|---|
| Events in a 10 minute capture | 31,872 |
| Average speed | 53.1 events/sec |
| Median lag from Jetstream | 0.18s |
