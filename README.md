# narrative-radar

Tracks how brands and public figures are talked about on Bluesky, in real time.

Work in progress. Right now it reads every public post, finds the names in `names.py`, and saves each mention to Postgres.

Jetstream -> `ingest.py` -> Redpanda -> `worker.py` -> Postgres

## Files

- `jetstream.py` reads live posts and picks up where it left off after a disconnect
- `ingest.py` sends each post to Redpanda
- `names.py` lists who we track and how to spot them
- `worker.py` saves mentions to Postgres
- `schema.sql` is the mentions table
- `docker-compose.yml` runs Redpanda and Postgres

## Run it

```bash
echo "POSTGRES_PASSWORD=$(openssl rand -hex 16)" > .env
docker compose up -d
docker compose exec redpanda rpk topic create posts -p 3 -c retention.ms=259200000
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

Then run these in two terminals:

```bash
.venv/bin/python ingest.py
env $(cat .env) .venv/bin/python worker.py
```

## Numbers so far

Measured on an HP ProDesk mini PC (i5-6500T, 16GB RAM), Dec 21 2026.

| Metric | Result |
|---|---|
| Usual speed | about 50 events/sec |
| Busiest 10 seconds | 3,488 events/sec |
| Median lag from Jetstream | 0.18s |
