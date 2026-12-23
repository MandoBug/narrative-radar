# narrative-radar

Watches Bluesky in real time and shows when people suddenly start talking about a brand or public figure.

It runs around the clock on Kubernetes (k3s), on a mini PC at home. It only tracks brands and public figures, never private people.

**[See the live dashboard](https://homelab.taila5a760.ts.net:8443)** (counts only, no posts)

![Dashboard showing how many people are talking about each name](docs/dashboard.png)

## How it works

```mermaid
flowchart LR
    jetstream[Jetstream] --> ingest[ingest.py] --> redpanda[(Redpanda)] --> worker[worker.py] --> postgres[(Postgres)] --> grafana[Grafana]
    ingest & worker -.-> prometheus[Prometheus] -.->|if posts stop| discord[Discord]
    postgres <--> dbt[dbt, every night]
```

- **`ingest.py`** reads the live stream, compressed to save bandwidth, and puts every post in Redpanda.
- **Redpanda** holds the last 3 days of posts, so nothing is lost if the worker stops, and old posts can be run through new code.
- **`worker.py`** finds the names in `names.py` and saves each mention.
- **Postgres** stores the mentions and works out what is unusual (`spikes.sql`) and what was copied (`copied_posts.sql`).
- **dbt** counts each finished day at night and checks the results, so there is a small history that can be kept for years.
- **Grafana** shows it all.
- **Prometheus** checks every 15 seconds that posts are still moving, and sends a Discord message when they are not.

## What counts as a spike

Each name is compared to itself. A spike is a 10 minute window with at least 3 times the usual number of people for that name, and at least 10 of them.

It counts people, not posts. One account posting 500 times is still one person.

## What it caught

On December 22, 2026, SpaceX caught a returning Starship with its launch tower at about 11:45 AM Pacific. One person had posted about SpaceX that minute. The next minute it was 9, and the count passed the spike limit before 11:50. It is the pink line in the picture above.

It is not always right. Earlier that morning it flagged Tesla for 13 people who were all talking about different things. A spike says where to look, and someone still has to read the posts.

## What counts as copied text

The dashboard lists any text that 3 or more accounts posted within minutes of each other. Links, @names, punctuation and capitals are ignored, so small edits to those do not hide a copy.

This does not prove the accounts are working together. People sharing the same headline look the same, so a person still has to check. It also misses copies where someone changed a word.

## Numbers

Measured on an HP ProDesk with an i5-6500T and 16GB of RAM.

| | |
|---|---|
| Normal traffic | about 45 posts/sec |
| Busiest 10 seconds | 3,488 posts/sec |
| Replaying 1.2 million stored posts | about 28,000 posts/sec |
| From Bluesky's stream to the database, in a normal minute | half in under 0.8s, 95% in under 2s |
| The same, over a full hour with a flood in it | half in under 16s, 95% in under 90s |
| Download per post | about 480 bytes compressed, over 1,200 before |
| From a stopped ingester to a Discord message | about 5 and a half minutes |

A flood is Jetstream sending an account's whole history again, sometimes tens of thousands of posts at once. The dashboard runs late until it passes, but no posts are lost.

## Problems I ran into

**The dashboard went quiet for 3 minutes.** I blamed the database, but the silence started 77 seconds before it restarted. One account's 62,920 posts had landed in the stream at once, and everyone else's posts were stuck behind them.

**1 in 8 mentions was an old post.** Jetstream sometimes sends an account's whole history again, so posts from 2024 looked brand new. The worker now skips anything written more than a day before it was seen. I replayed the stored posts through the fix, and it removed 275 of 2,160 mentions.

**The replay crashed the worker in a loop.** The Kafka client refused to save its place because the old posts looked older than its bookmark. The worker now says exactly which offsets to save. It had processed the same batch again and again by then, but the counts never moved, because each mention can only be saved once.

## Choices

- **Repeats over losses.** The worker saves to Postgres before it moves its place in Redpanda, and the ingester restarts from slightly too early. Both can repeat work, and the primary key ignores repeats.
- **Posts are split by account.** This keeps each account's posts in order, so a delete never gets ahead of its post. The cost is that one very busy account can fill up one partition.
- **dbt for history, not for spikes.** Spikes have to show up within minutes, so they are worked out when the dashboard asks. Finished days do not change much, so they are counted once at night.
- **Redpanda instead of Kafka.** It works the same way for this and uses less memory.
- **The public page has its own database login.** It can read counts and nothing else, so nobody can use the page to pull up posts or accounts.
- **Alerts watch the data, not the programs.** During the quiet spells every container said it was up. The alerts count finished posts instead.
- **Kubernetes on one machine.** Docker Compose was enough for this. I moved it to learn how Kubernetes keeps a system running and updates it.

## Run it

Make the passwords first. They stay in `.env`, which is never committed:

```bash
for name in POSTGRES_PASSWORD GRAFANA_DB_PASSWORD GRAFANA_PUBLIC_DB_PASSWORD GRAFANA_ADMIN_PASSWORD; do echo "$name=$(openssl rand -hex 16)"; done > .env
echo "DISCORD_WEBHOOK=your webhook link" >> .env
```

**On Kubernetes.** This is how it runs at home. `kustomization.yaml` lists everything that starts, and `k8s/k3s.yaml` has the settings for k3s. Change the address in there to your own.

```bash
sudo install -D -m 644 k8s/k3s.yaml /etc/rancher/k3s/config.yaml
curl -sfL https://get.k3s.io | sh -
sudo kubectl create namespace radar
sudo kubectl create secret generic passwords --namespace radar --from-env-file=.env
sudo kubectl apply -k .
```

The dashboard is at http://localhost:30300.

**On a laptop, with Docker Compose:**

```bash
docker compose up -d redpanda
docker compose exec redpanda rpk topic create posts -p 3 -c retention.ms=259200000 -c retention.bytes=10737418240
docker compose up -d --build
```

The dashboard is at http://localhost:3000.

## How a change gets to the box

1. A pull request runs the tests and builds the image.
2. Merging it updates `main`.
3. Argo CD, running on the box, sees the change within a few minutes and applies it. It also undoes changes made by hand, so the repo always matches what is running.

![Argo CD showing every part of the project running and healthy](docs/argocd.png)

The passwords never go through GitHub. They were put in the cluster once, by hand.

## Tests

GitHub runs them on every pull request, with a real Postgres and a small fake Jetstream. One of them replays a bug I shipped: posts that all share the same time, with a connection that keeps dropping. The alerts have tests too, using Prometheus's own test tool, and dbt checks the daily history every night.

## Next

- Find out what limits the speed in a flood now. The busiest script uses a third of one CPU core, so it is not the CPU
- Catch copies where a few words were changed
- Check how old the accounts behind a copy are
- Sentiment for each mention
