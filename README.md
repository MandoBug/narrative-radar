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
- `docker-compose.yml` runs everything
- `grafana/` sets up the dashboard

## Run it

```bash
for name in POSTGRES_PASSWORD GRAFANA_DB_PASSWORD GRAFANA_ADMIN_PASSWORD; do echo "$name=$(openssl rand -hex 16)"; done > .env
docker compose up -d redpanda
docker compose exec redpanda rpk topic create posts -p 3 -c retention.ms=259200000
docker compose up -d --build
```

Watch it work:

```bash
docker compose logs -f ingester worker
```

The dashboard is at http://localhost:3000.

## Numbers so far

Measured on an HP ProDesk mini PC (i5-6500T, 16GB RAM), Dec 21 2026.

| Metric | Result |
|---|---|
| Usual speed | about 50 events/sec |
| Busiest 10 seconds | 3,488 events/sec |
| Median lag from Jetstream | 0.18s |
| Replaying stored posts | about 28,000 events/sec |