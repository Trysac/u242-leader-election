# Testing

## Running

```sh
go test -cover .          # tests with coverage summary
go run ./scripts/check    # every gate, as CI and the factory run it
```

## Policy

The tests are Go `_test.go` files in package `leaderelection_test` beside the implementation. They exercise the public API and cover the acceptance criteria: `MemoryStore` term rules with a fake clock; `Elector` callbacks, step-down, `IsLeader` and `Term`; `PostgresStore` SQL and args through an injected `Querier`, including `sql.ErrNoRows`; `RedisStore` `Eval` args; `NewElector` validation; `Run` returning `ctx.Err()` after cancellation and releasing a held lease; and `Step` with `IsLeader` under the race detector. Edge cases include two electors on one `MemoryStore` never both reporting `IsLeader()` at the same fake instant, a `Step` after context cancellation, and a nil `OnStartedLeading`.

Tests assert observable effects: return values, returned errors through `errors.Is`, and error messages. They are deterministic: no network, no wall clock and no dependence on test order.

## Tiers

- Local tier: unit and property tests, plus conformance on small fixtures kept in the repository.
- CI tier: conformance that needs an external tool or a download. Start the file with `//go:build conformance`; `scripts/check` adds `-tags=conformance` only in CI unless `FABRICA_CI=1`. The CI `conformance` job sets `FABRICA_CI=1` and runs the full suite. Tagged tests skip cleanly when their tool is missing.

## Layout

`<file>_test.go` sits next to the file it tests. Fixtures and golden files go in `testdata/` if present.

## Against real servers

`realtest/` is a separate module, so its database drivers never reach the library. Without `PG_URL` or `REDIS_ADDR`
its tests are skipped.

```sh
docker run -d --rm --name le-pg -e POSTGRES_HOST_AUTH_METHOD=trust -p 127.0.0.1:55432:5432 postgres:17.12-alpine
docker run -d --rm --name le-redis -p 127.0.0.1:56379:6379 redis:8.4-alpine
cd realtest && PG_URL=postgres://postgres@127.0.0.1:55432/postgres REDIS_ADDR=127.0.0.1:56379 go test -race ./...
docker stop le-pg le-redis
```

They cover the lease life cycle, 50 candidates at once, and a leader whose store answers late and then hangs.
