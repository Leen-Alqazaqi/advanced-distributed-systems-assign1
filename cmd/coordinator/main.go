// coordinator: REST API for clients + gRPC server for workers (Part 3).
//
//	coordinator -http :8080 -grpc :50051 -range 1000000
package main

import (
	"flag"
	"log"
	"net"
	"net/http"
	"time"

	"google.golang.org/grpc"

	pb "ads-a1/proto/powpb"
)

func main() {
	var cfg Config
	flag.StringVar(&cfg.HTTPAddr, "http", ":8080", "HTTP (REST) listen address")
	flag.StringVar(&cfg.GRPCAddr, "grpc", ":50051", "gRPC listen address for workers")
	flag.Uint64Var(&cfg.RangeSize, "range", 1_000_000, "number of nonces in each range given to a worker")
	flag.DurationVar(&cfg.HeartbeatInterval, "hb-interval", 1*time.Second, "how often workers must send a heartbeat")
	flag.DurationVar(&cfg.HeartbeatTimeout, "hb-timeout", 3*time.Second, "declare a worker dead after this long without a heartbeat")
	flag.DurationVar(&cfg.ProgressInterval, "progress", 500*time.Millisecond, "how often SSE progress events are sent")
	flag.Parse()
	log.SetFlags(log.Ltime | log.Lmicroseconds)
	log.SetPrefix("[coordinator] ")
	if cfg.RangeSize == 0 {
		log.Fatal("-range must be > 0")
	}

	c := NewCoordinator(cfg)
	go c.monitorHeartbeats()

	lis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		log.Fatalf("gRPC listen: %v", err)
	}
	g := grpc.NewServer()
	pb.RegisterCoordinatorServer(g, c)
	go func() {
		if err := g.Serve(lis); err != nil {
			log.Fatal(err)
		}
	}()

	log.Printf("gRPC on %s, REST on %s, range size %d, heartbeat timeout %v",
		lis.Addr(), cfg.HTTPAddr, cfg.RangeSize, cfg.HeartbeatTimeout)
	log.Fatal(http.ListenAndServe(cfg.HTTPAddr, c.routes()))
}
