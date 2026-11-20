# ENCS5324 Assignment 1
Leen Alqazaqi - 1220380

- Part 2: `stock-server` and `stock-client`, a stock price gRPC service (unary, server streaming, client streaming).
- Part 3: `coordinator` and `worker`, the distributed proof-of-work nonce search (REST for clients, gRPC between coordinator and workers).

## Folders

```
proto/stockpb/   stock.proto (Part 2) and the generated Go code
proto/powpb/     pow.proto (Part 3) and the generated Go code
cmd/             stock-server, stock-client, coordinator, worker
scripts/         run_tests.sh (all Part 4 tests), demo.sh (same tests step by step)
test-output/     logs and results from my test run
```

## Build

Needs Go 1.22 or newer.

```bash
go mod tidy
go build -o bin/ ./cmd/...
```

The generated `.pb.go` files are included. To generate them again:

```bash
protoc -I proto --go_out=. --go_opt=module=ads-a1 --go-grpc_out=. --go-grpc_opt=module=ads-a1 \
       proto/stockpb/stock.proto proto/powpb/pow.proto
```

## Run Part 2

```bash
./bin/stock-server -addr :50052
./bin/stock-client quote AAPL
./bin/stock-client watch -n 5 -every 500 AAPL TSLA
./bin/stock-client orders
```

## Run Part 3

```bash
./bin/coordinator -http :8080 -grpc :50051 -range 1000000
./bin/worker -coordinator localhost:50051 -count 4

curl -s -X POST localhost:8080/jobs -d '{"data":"hello","difficulty":5}'
curl -s localhost:8080/jobs/<id>
curl -N localhost:8080/jobs/<id>/events
curl -s -X DELETE localhost:8080/jobs/<id>
curl -s localhost:8080/jobs
curl -s localhost:8080/workers
```

Web page: http://localhost:8080/

Coordinator flags: `-http`, `-grpc`, `-range`, `-hb-interval` (1s), `-hb-timeout` (3s), `-progress` (500ms).
Worker flags: `-coordinator`, `-count`, `-port`, `-host`, `-progress` (100ms).

## Tests

```bash
bash scripts/run_tests.sh test-output   # needs curl and jq
bash scripts/demo.sh                    # step by step, press Enter after each screen
```
