# chirp

small twitter clone

## Getting started

Needs Go, Docker, [kind](https://kind.sigs.k8s.io), kubectl and [Tilt](https://tilt.dev). TypeScript checks need [Bun](https://bun.sh). `make loadtest` also needs [k6](https://k6.io).

```sh
make up      # create .env and the kind cluster, then start Tilt
make smoke   # end-to-end check
make seed    # 1,000 users, 50,000 tweets
```

The gateway is at [http://localhost:8080](http://localhost:8080). Grafana is at [http://localhost:3000](http://localhost:3000) and Prometheus is at [http://localhost:9090](http://localhost:9090). The Chirp API dashboard shows request rate, latency, product events (tweets created vs failed, logins, follows), app and Redis cache stats, Postgres replica lag, fanout stream lag, and Go runtime metrics (goroutines, heap, GOMAXPROCS, threads).

| Command                   | Use                                                         |
| ------------------------- | ----------------------------------------------------------- |
| `make up`                 | Start API                                                   |
| `make down`               | Stop the stack                                              |
| `make destroy`            | Delete the cluster and its data                             |
| `make test` / `make lint` | Test or lint Go modules and TypeScript                      |
| `make migrate`            | Apply migrations by hand. Services also apply them on start |
| `make generate`           | Regenerate the sqlc code                                    |
| `make loadtest`           | Run the k6 timeline test. Run `make seed` first             |
| `bun run format:fix`      | Format TypeScript with oxfmt                                |

## kubectl

```sh
kubectl config use-context kind-chirp

kubectl -n chirp get pods
kubectl -n chirp logs -f deploy/gateway
kubectl -n chirp describe deploy/gateway
kubectl -n chirp get events --sort-by=.lastTimestamp
kubectl -n chirp rollout restart deploy/gateway

kubectl -n chirp exec -it statefulset/postgres -- psql -U postgres -d chirp
kubectl -n chirp exec -it statefulset/postgres-replica -- psql -U postgres -d chirp
kubectl -n chirp exec -it statefulset/redis -- redis-cli -c
```

Deployments: `gateway`, `auth`, `users`, `tweets`, `timeline`, `fanout-worker`, `prometheus`, `grafana`.

Postgres writes go to `postgres`. Tweets and users send reads to `postgres-replica`. Redis is a 6-node cluster (3 primaries, 3 replicas). Each service exposes `GET /metrics`, including HTTP, product, cache, and Go runtime series. Fanout also exports stream lag and pending counts.

## API

All routes go through the gateway. All routes except `/v1/auth/*` need `Authorization: Bearer <access_token>`.

```sh
TOKEN=$(curl -s localhost:8080/v1/auth/signup \
  -d '{"handle":"alice","password":"password123"}' | jq -r .access_token)

curl localhost:8080/v1/tweets -H "Authorization: Bearer $TOKEN" -d '{"text":"hello"}'
```

| Method       | Path                         | Body                             |
| ------------ | ---------------------------- | -------------------------------- |
| POST         | `/v1/auth/signup`            | `handle`, `password`             |
| POST         | `/v1/auth/login`             | `handle`, `password`             |
| POST         | `/v1/auth/refresh`           | `refresh_token`                  |
| POST         | `/v1/auth/logout`            | `refresh_token`                  |
| GET          | `/v1/me`                     |                                  |
| GET          | `/v1/users/{handle}`         |                                  |
| PATCH        | `/v1/users/me`               | `display_name`, `bio`            |
| POST, DELETE | `/v1/users/{id}/follow`      |                                  |
| GET          | `/v1/users/{id}/followers` * |                                  |
| GET          | `/v1/users/{id}/following` * |                                  |
| POST         | `/v1/tweets`                 | `text`, `reply_to_id` (optional) |
| GET, DELETE  | `/v1/tweets/{id}`            |                                  |
| POST, DELETE | `/v1/tweets/{id}/like`       |                                  |
| POST, DELETE | `/v1/tweets/{id}/retweet`    |                                  |
| GET          | `/v1/tweets/{id}/replies` *  |                                  |
| GET          | `/v1/timeline/home` *        |                                  |
| GET          | `/v1/timeline/users/{id}` *  |                                  |

\* Paginated: `?limit=20&cursor=<next_cursor>`. The maximum `limit` is 100.

Each service also has `GET /healthz`, `GET /readyz`, and `GET /metrics`. Import `insomnia.yaml` into Insomnia for sample requests.
