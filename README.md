# Streaming Sandbox

Small Docker labs that go with [The Streaming Sandbox](https://thestreamingsandbox.substack.com) on Substack.

| | |
|--|--|
| **Post** | [Backpressure: when the slow stage sets the pace](https://thestreamingsandbox.substack.com) |
| **Lab** | [sandbox/backpressure](./sandbox/backpressure/) — Java or Python via Docker |

```bash
cd sandbox/backpressure
docker compose build
docker compose run --rm python --producer-rate 12 --consumer-rate 4 --capacity 20 --seconds 15 --policy block
```

Write-ups live on Substack. This repo is the runnable lab only.
