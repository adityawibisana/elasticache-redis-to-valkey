# elasticache-redis-to-valkey

A small web app that copies every key from an old Redis to Valkey (for example ElastiCache Serverless for Valkey).
Written in Rust and shipped as one Docker image.

![Migration running](docs/running.png)

- Shows the connection status of both sides.
- **Start / Stop / Resume / Reset**, with progress, speed and ETA.
- Resumes where it stopped, even after a container restart (the checkpoint is stored in Valkey).
- Gentle on the old Redis: a speed cap, a memory cap, and an automatic pause when the old Redis gets slow.
- Works with ElastiCache (cluster mode on or off), Redis Cloud / Redis Enterprise and other hosted Redis.

![Migration done](docs/done.png)

## Configuration

| Variable | Default | |
|---|---|---|
| `REDIS_HOST` | required | Old Redis host |
| `REDIS_PORT` | `6379` | |
| `REDIS_PASSWORD` | – | |
| `REDIS_TLS_ENABLED` | `false` | |
| `REDIS_TLS_INSECURE` | `false` | Skip TLS certificate checks (needed for Redis Cloud's own CA) |
| `VALLKEY` | required | `host:port` (TLS on), or `rediss://user:pass@host:port` |
| `ADMIN_PASSWORD` | – | Password for the page (any username). Set it. |
| `MAX_MB_PER_SEC` | `10` | Speed cap, `0` = unlimited |
| `BATCH_MB` | `50` | Max key data in memory at once |
| `CONCURRENCY` | `4` | Keys copied in parallel |
| `BIG_KEY_MB` | `8` | Bigger keys are copied in chunks |

Less common: `REDIS_USERNAME`, `REDIS_CLUSTER` / `VALKEY_CLUSTER` (`auto`, `true` or `false`; default `auto`),
`VALKEY_PASSWORD`, `VALKEY_TLS_INSECURE`, `SCAN_COUNT` (`100`), `PORT` (`8080`).

Tip: on ElastiCache, point `REDIS_HOST` at the **reader endpoint** so the primary isn't touched.

## How it works

`SCAN`, then per key `DUMP` → `RESTORE … REPLACE`, which keeps the type and TTL.
Big keys, or every key if Valkey rejects `RESTORE`, are copied type by type in chunks.
After each SCAN page, progress is saved to `__migrator:state` in Valkey.
A lock key stops two instances from running at once.

## Limits

- It's a copy, not a sync. Keys changed or deleted in the old Redis after they were copied aren't updated.
  Press Reset, then Start, right before cutover to copy everything again.
- Only db0 is copied. Module types (RedisJSON, …) can't be restored into Valkey and show up as failed keys.
- When done, delete `__migrator:state` from Valkey.

## Build and run

```sh
docker build -t redis-migrator .
docker run -p 8080:8080 -e REDIS_HOST=... -e REDIS_PASSWORD=... -e REDIS_TLS_ENABLED=true \
  -e VALLKEY=my-cache.serverless.apse1.cache.amazonaws.com:6379 -e ADMIN_PASSWORD=... redis-migrator
```

ElastiCache only accepts connections from inside its VPC, so run the container there (e.g. one ECS task).
`GET /healthz` is an open health check.

Push to ECR:

```sh
aws ecr get-login-password --region $REGION | docker login --username AWS --password-stdin $ACCOUNT.dkr.ecr.$REGION.amazonaws.com
docker build --platform linux/amd64 -t $ACCOUNT.dkr.ecr.$REGION.amazonaws.com/redis-migrator:latest .
docker push $ACCOUNT.dkr.ecr.$REGION.amazonaws.com/redis-migrator:latest
```

## Local test

Redis 7.2 → a 3-node Valkey 8 cluster, seeded with about 125k keys of every type:

```sh
docker compose -f test/docker-compose.yml up -d --build
docker compose -f test/docker-compose.yml run --rm seed
# open http://localhost:8080, password "admin"
```
