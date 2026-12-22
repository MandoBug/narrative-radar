"""The numbers Prometheus collects from the ingester and the worker."""

from prometheus_client import Counter, Gauge, Histogram

PORT = 8000

POSTS_SAVED = Counter("radar_posts_saved", "Posts the ingester saved to Redpanda")

NEWEST_POST = Gauge(
    "radar_newest_post_seconds",
    "When Jetstream saw the newest post the worker has finished",
)

# From a tenth of a second to 30 minutes, which is a bad flood.
DELAY = Histogram(
    "radar_delay_seconds",
    "Time from Jetstream seeing a post to Postgres saving it",
    buckets=[0.1, 0.2, 0.3, 0.5, 1, 2, 5, 10, 30, 60, 300, 600, 1800],
)
