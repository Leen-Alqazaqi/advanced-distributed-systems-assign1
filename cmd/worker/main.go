// worker: searches nonce ranges for the coordinator (Part 3).
//
//	worker -coordinator localhost:50051            # one worker
//	worker -coordinator localhost:50051 -count 4   # four workers in one process
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "ads-a1/proto/powpb"
)

// checkEvery: how many nonces between two checks of the context and the
// progress timer. Small enough to stop within about a millisecond.
const checkEvery = 4096

type worker struct {
	pb.UnimplementedWorkerServer
	name          string
	coordinator   pb.CoordinatorClient
	addr          string
	progressEvery time.Duration

	mu sync.Mutex
	id string
}

func (w *worker) logf(format string, args ...any) {
	w.mu.Lock()
	id := w.id
	w.mu.Unlock()
	if id == "" {
		id = w.name
	}
	log.Printf("[worker %s] "+format, append([]any{id}, args...)...)
}

// Search scans [start, end) and streams Progress messages, then one Result.
func (w *worker) Search(req *pb.SearchRequest, stream pb.Worker_SearchServer) error {
	ctx := stream.Context() // cancelled when the coordinator cancels the call
	d := int(req.GetDifficulty())
	if d < 1 || d > 64 {
		return status.Error(codes.InvalidArgument, "bad difficulty")
	}
	w.logf("job %s: searching range [%d, %d)", req.GetJobId(), req.GetStart(), req.GetEnd())
	start := time.Now()

	buf := make([]byte, 0, len(req.GetData())+20)
	buf = append(buf, req.GetData()...)
	prefix := len(buf)
	var checked uint64
	lastReport := time.Now()

	for n := req.GetStart(); n < req.GetEnd(); n++ {
		if checked%checkEvery == 0 {
			if err := ctx.Err(); err != nil {
				w.logf("job %s: search of [%d, %d) STOPPED (context cancelled) after %d nonces",
					req.GetJobId(), req.GetStart(), req.GetEnd(), checked)
				return status.FromContextError(err).Err()
			}
			if time.Since(lastReport) >= w.progressEvery {
				lastReport = time.Now()
				if err := stream.Send(&pb.SearchUpdate{Update: &pb.SearchUpdate_Progress{
					Progress: &pb.Progress{Checked: checked, Current: n}}}); err != nil {
					return err
				}
			}
		}
		data := strconv.AppendUint(buf[:prefix], n, 10) // data + nonce
		sum := sha256.Sum256(data)
		checked++
		if hasZeroPrefix(sum[:], d) {
			h := hex.EncodeToString(sum[:])
			w.logf("job %s: FOUND nonce %d (hash %s) after %d nonces in %v",
				req.GetJobId(), n, h, checked, time.Since(start).Round(time.Millisecond))
			return stream.Send(&pb.SearchUpdate{Update: &pb.SearchUpdate_Result{
				Result: &pb.Result{Found: true, Nonce: n, Hash: h, Checked: checked}}})
		}
	}
	w.logf("job %s: range [%d, %d) has no solution (%v)", req.GetJobId(), req.GetStart(), req.GetEnd(),
		time.Since(start).Round(time.Millisecond))
	return stream.Send(&pb.SearchUpdate{Update: &pb.SearchUpdate_Result{
		Result: &pb.Result{Found: false, Checked: checked}}})
}

// hasZeroPrefix reports whether the hex form of sum starts with d '0' digits.
// Each byte is two hex digits, so we check whole bytes, then half a byte.
func hasZeroPrefix(sum []byte, d int) bool {
	for i := 0; i < d/2; i++ {
		if sum[i] != 0 {
			return false
		}
	}
	return d%2 == 0 || sum[d/2]>>4 == 0
}

// register calls RegisterWorker and then sends heartbeats forever. If the
// coordinator forgets us (NotFound) or restarts, we register again.
func (w *worker) registerAndHeartbeat(ctx context.Context) {
	for ctx.Err() == nil {
		rctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		rep, err := w.coordinator.RegisterWorker(rctx, &pb.RegisterRequest{Address: w.addr})
		cancel()
		if err != nil {
			w.logf("register failed: %v (retrying)", err)
			time.Sleep(time.Second)
			continue
		}
		w.mu.Lock()
		w.id = rep.GetWorkerId()
		w.mu.Unlock()
		w.logf("registered with coordinator (my address %s)", w.addr)

		interval := time.Duration(rep.GetHeartbeatIntervalMs()) * time.Millisecond
		t := time.NewTicker(interval)
		for range t.C {
			hctx, cancel := context.WithTimeout(ctx, interval)
			_, err := w.coordinator.Heartbeat(hctx, &pb.HeartbeatRequest{WorkerId: rep.GetWorkerId()})
			cancel()
			if status.Code(err) == codes.NotFound {
				w.logf("coordinator does not know me any more -> registering again")
				break
			}
			if err != nil {
				w.logf("heartbeat failed: %v", err)
			}
		}
		t.Stop()
	}
}

func main() {
	coord := flag.String("coordinator", "localhost:50051", "coordinator gRPC address")
	host := flag.String("host", "localhost", "host name the coordinator uses to reach this worker")
	port := flag.Int("port", 0, "port of the first worker (0 = pick free ports)")
	count := flag.Int("count", 1, "number of workers to start in this process")
	progress := flag.Duration("progress", 100*time.Millisecond, "how often to send progress messages")
	flag.Parse()
	log.SetFlags(log.Ltime | log.Lmicroseconds)

	conn, err := grpc.NewClient(*coord, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	for i := 0; i < *count; i++ {
		p := 0
		if *port != 0 {
			p = *port + i
		}
		lis, err := net.Listen("tcp", fmt.Sprintf(":%d", p))
		if err != nil {
			log.Fatalf("listen: %v", err)
		}
		w := &worker{
			name: fmt.Sprintf("pid%d-%d", os.Getpid(), i), coordinator: pb.NewCoordinatorClient(conn),
			addr: fmt.Sprintf("%s:%d", *host, lis.Addr().(*net.TCPAddr).Port), progressEvery: *progress,
		}
		g := grpc.NewServer()
		pb.RegisterWorkerServer(g, w)
		go g.Serve(lis)
		go w.registerAndHeartbeat(ctx)
	}
	<-ctx.Done()
	log.Printf("worker process shutting down")
}
