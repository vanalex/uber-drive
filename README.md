# uber-drive

A Scala 3 port of the two core "Great" options from the Uber system design
(Hello Interview breakdown, lab in `system-design-patterns/06-system-designs/uber`):

| Deep dive | Option | Code |
|---|---|---|
| 1. Frequent location updates and proximity search | Live locations in a Redis geo set (`GEOADD` / `GEOSEARCH`) plus a sweep for drivers who stop reporting | `uberdrive.location.DriverLocationStore` |
| 3. Never offer two rides to one driver at once | Per-driver Redis lock, `SET NX PX` with the accept window as TTL and a token-checked release | `uberdrive.lock.DriverLock` |

`uberdrive.ride.RideMatcher` joins them: it creates the ride in Postgres, finds nearby available
drivers in Redis, and offers the ride to one driver at a time while holding that driver's lock.

## Postgres decides, Redis speeds it up

Redis (the available set and the locks) narrows the candidates and stops two matchers from
offering the same driver at once. Postgres has the final say on who drives whom:

- **One active ride per driver** is enforced by the unique index `rides_one_active_ride_per_driver`
  (migration V2). A driver Redis wrongly lists as free is refused when the ride is offered.
- **Every status change is conditional** (`... WHERE status = <expected>`) and follows the trip
  state machine in `domain/Ride.scala`, so a stale caller can't overwrite a ride that moved on.
- **Postgres is written first, Redis second.** A crash in between leaves Redis stale, never the
  database. `ride.Reconciler` cancels rides stuck in `matching`/`driver_assigned` and rebuilds the
  Redis available set from Postgres; run it periodically (the demo runs it at startup).
- **Driver timestamps come from Redis's clock** (`TIME` inside the scripts), so app servers with
  skewed clocks agree on which drivers are stale.

## Database migrations

`db/init.sql` is version 1; the Postgres container runs it on first start. Later changes live in
`src/main/resources/db/migration` and are applied by Flyway (`uberdrive.db.Migrations`), which
`sbt run` and the tests call on startup.

## Run

```bash
docker compose up -d   # PostGIS, Redis, Adminer (:8080), RedisInsight (:5540)
sbt run                # walk-through of both options
sbt test               # integration tests against the containers
```

sbt 2 caches test results and doesn't notice environment changes; use `sbt testFull` to force a run
(for example after pointing `PG_URL` elsewhere).

Connection settings default to the compose stack; override with `REDIS_HOST`, `REDIS_PORT`,
`PG_URL`, `PG_USER`, `PG_PASSWORD`.

## Redis keys

| Key | Type | Holds |
|---|---|---|
| `drivers:locations` | geo set | latest position per `driver:<id>` |
| `drivers:last_seen` | sorted set | epoch seconds of each driver's last ping |
| `drivers:available` | set | drivers who may be offered a ride |
| `lock:driver:<id>` | string, with TTL | token of the ride currently offering to that driver |

Tests use a random key prefix per test and their own drivers, and delete their keys, drivers and
rides afterwards.

## Not covered

- The lock is on a single Redis node. If the primary fails over before the key is copied to a
  replica, two matchers can offer the same driver at once; the Postgres index still lets only one
  of them book the driver.
- The stale-driver sweep scans the whole geo set; at real scale the keys would be sharded by region.
- A driver's answer is a synchronous function call. In production it is a push notification and a
  wait, which deep dive 5 puts in a durable workflow (Temporal).
- The other "Great" options (adaptive update intervals, Kafka queue, Temporal, geographic sharding)
  need components this stack doesn't have.
