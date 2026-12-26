module github.com/Trysac/u242-leader-election/realtest

go 1.27.5

replace github.com/Trysac/u242-leader-election => ../

require (
	github.com/Trysac/u242-leader-election v0.0.0-00010101000000-000000000000
	github.com/jackc/pgx/v5 v5.14.0
	github.com/redis/go-redis/v9 v9.24.1
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.4 // indirect
	go.uber.org/atomic v1.12.0 // indirect
	golang.org/x/sync v0.22.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.41.0 // indirect
)
