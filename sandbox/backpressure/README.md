# Backpressure sandbox

Tiny simulator: **producer → queue → consumer**.

No Kafka. Set Producer (P) rate, Consumer (C) rate, and buffer capacity. Watch depth grow, hit the limit, and either **block** (backpressure) or run **unbounded** (rude mode).

```text
sandbox/backpressure/
  README.md
  docker-compose.yml
  python/     # simulate.py + Dockerfile
  java/       # Simulate.java + Dockerfile
```

## Quick start (Docker)

```bash
cd sandbox/backpressure
docker compose build

# Chronic mismatch — bounded queue, block when full
docker compose run --rm python \
  --producer-rate 12 --consumer-rate 4 --capacity 20 --seconds 15 --policy block

# Same idea in Java
docker compose run --rm java \
  --producer-rate 12 --consumer-rate 4 --capacity 20 --seconds 15 --policy block
```

## More runs

```bash
# Unbounded (rude) — depth grows without a ceiling
docker compose run --rm python \
  --producer-rate 12 --consumer-rate 4 --capacity 0 --seconds 15 --policy unbounded

# Spike then calm — buffer absorbs, then drains
docker compose run --rm python \
  --producer-rate 20 --consumer-rate 8 --capacity 40 --seconds 20 --policy block --spike-until 5

# Reject when full instead of blocking
docker compose run --rm java \
  --producer-rate 12 --consumer-rate 4 --capacity 20 --seconds 15 --policy reject
```

`--capacity 0` is only valid with `--policy unbounded`.

## Without Docker

```bash
python python/simulate.py --producer-rate 12 --consumer-rate 4 --capacity 20 --seconds 15 --policy block

cd java && javac Simulate.java && java Simulate \
  --producer-rate 12 --consumer-rate 4 --capacity 20 --seconds 15 --policy block
```

## What to watch

- `depth` vs `capacity`
- `produced`, `consumed`, `blocked` or `rejected`
- When `P > C`, depth grows ≈ `(P − C) × t` until the policy kicks in
