# narrative-radar

Tracks how brands and public figures are talked about on Bluesky, in real time.

Work in progress. Right now it reads every public post from Jetstream, Bluesky's live stream, and saves them to a file.

## Run it

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python capture.py --minutes 10
```

## Numbers so far

10 minute run on an HP ProDesk mini PC (i5-6500T, 16GB RAM), Dec 21 2026:

| Metric | Result |
|---|---|
| Events | 31,872 |
| Average speed | 53.1 events/sec |
| Median lag | 0.18s |
| Reconnects | 0 |

Lag is the time from Jetstream seeing a post to this script receiving it.
