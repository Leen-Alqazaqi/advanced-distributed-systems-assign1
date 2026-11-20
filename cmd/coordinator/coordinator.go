package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "ads-a1/proto/powpb"
)

// Config holds the command-line settings of the coordinator.
type Config struct {
	HTTPAddr          string
	GRPCAddr          string
	RangeSize         uint64
	HeartbeatInterval time.Duration
	HeartbeatTimeout  time.Duration
	ProgressInterval  time.Duration
}

// WorkerInfo is what the coordinator knows about one registered worker.
type WorkerInfo struct {
	ID         string
	Addr       string
	Registered time.Time

	conn   *grpc.ClientConn
	client pb.WorkerClient

	// ctx is cancelled when the worker is declared dead. It is joined with
	// the job context in every Search call, so a dead worker's search is
	// abandoned and its range is re-assigned.
	ctx    context.Context
	cancel context.CancelFunc

	// fields below are protected by Coordinator.mu
	alive         bool
	lastHeartbeat time.Time
	deathReason   string
	jobID         string
	rng           Range
	busy          bool
	rangesDone    int
}

// Coordinator owns all jobs and workers.
type Coordinator struct {
	pb.UnimplementedCoordinatorServer
	cfg Config

	mu      sync.Mutex
	cond    *sync.Cond // signalled when a job is added or a worker dies
	jobs    map[string]*Job
	order   []*Job // jobs in submission order
	rr      int    // round-robin position for fair scheduling between jobs
	workers map[string]*WorkerInfo
	wOrder  []*WorkerInfo
	nextWID int
}

func NewCoordinator(cfg Config) *Coordinator {
	c := &Coordinator{cfg: cfg, jobs: map[string]*Job{}, workers: map[string]*WorkerInfo{}}
	c.cond = sync.NewCond(&c.mu)
	return c
}

// gRPC service called by workers

func (c *Coordinator) RegisterWorker(ctx context.Context, req *pb.RegisterRequest) (*pb.RegisterReply, error) {
	if req.GetAddress() == "" {
		return nil, status.Error(codes.InvalidArgument, "address is required")
	}
	conn, err := grpc.NewClient(req.GetAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "bad address: %v", err)
	}
	c.mu.Lock()
	c.nextWID++
	wctx, cancel := context.WithCancel(context.Background())
	w := &WorkerInfo{
		ID: "w" + strconv.Itoa(c.nextWID), Addr: req.GetAddress(), Registered: time.Now(),
		conn: conn, client: pb.NewWorkerClient(conn), ctx: wctx, cancel: cancel,
		alive: true, lastHeartbeat: time.Now(),
	}
	c.workers[w.ID] = w
	c.wOrder = append(c.wOrder, w)
	c.mu.Unlock()

	log.Printf("worker %s registered (address %s)", w.ID, w.Addr)
	go c.runWorker(w)
	return &pb.RegisterReply{WorkerId: w.ID, HeartbeatIntervalMs: c.cfg.HeartbeatInterval.Milliseconds()}, nil
}

func (c *Coordinator) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatReply, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	w, ok := c.workers[req.GetWorkerId()]
	if !ok || !w.alive {
		// The worker must register again (e.g. it was declared dead).
		return nil, status.Errorf(codes.NotFound, "unknown or dead worker %q", req.GetWorkerId())
	}
	w.lastHeartbeat = time.Now()
	return &pb.HeartbeatReply{Ok: true}, nil
}

// monitorHeartbeats declares a worker dead when it misses heartbeats.
func (c *Coordinator) monitorHeartbeats() {
	t := time.NewTicker(c.cfg.HeartbeatTimeout / 4)
	defer t.Stop()
	for range t.C {
		c.mu.Lock()
		var dead []*WorkerInfo
		for _, w := range c.wOrder {
			if w.alive && time.Since(w.lastHeartbeat) > c.cfg.HeartbeatTimeout {
				dead = append(dead, w)
			}
		}
		c.mu.Unlock()
		for _, w := range dead {
			c.markDead(w, fmt.Sprintf("no heartbeat for %v", c.cfg.HeartbeatTimeout))
		}
	}
}

func (c *Coordinator) markDead(w *WorkerInfo, reason string) {
	c.mu.Lock()
	if !w.alive {
		c.mu.Unlock()
		return
	}
	w.alive, w.deathReason = false, reason
	c.cond.Broadcast() // wake its runWorker loop so it can exit
	c.mu.Unlock()
	log.Printf("worker %s declared DEAD: %s", w.ID, reason)
	w.cancel() // abort its in-flight Search -> range gets re-assigned
}

// Jobs

func (c *Coordinator) AddJob(data string, difficulty int) *Job {
	j := newJob(data, difficulty)
	c.mu.Lock()
	c.jobs[j.ID] = j
	c.order = append(c.order, j)
	c.cond.Broadcast() // idle workers can start on it
	c.mu.Unlock()
	log.Printf("job %s submitted: data=%q difficulty=%d", j.ID, data, difficulty)
	go c.progressPublisher(j)
	return j
}

func (c *Coordinator) GetJob(id string) (*Job, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	j, ok := c.jobs[id]
	return j, ok
}

func (c *Coordinator) Jobs() []*Job {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]*Job(nil), c.order...)
}

// CancelJob is called by DELETE /jobs/{id}.
func (c *Coordinator) CancelJob(j *Job) bool {
	ok, others := j.finish(StatusCancelled, 0, "", "")
	if ok {
		log.Printf("job %s CANCELLED by client -> cancelling %d active worker search(es)", j.ID, others)
	}
	return ok
}

// progressPublisher pushes a progress event to SSE subscribers periodically.
func (c *Coordinator) progressPublisher(j *Job) {
	t := time.NewTicker(c.cfg.ProgressInterval)
	defer t.Stop()
	for {
		select {
		case <-j.ctx.Done():
			return
		case <-t.C:
			j.publishProgress()
		}
	}
}

// Scheduling

// nextAssignment blocks until there is a running job, then returns it and a
// range for worker w. Jobs are served round-robin so concurrent jobs share
// the workers fairly. It returns ok=false when the worker is dead.
func (c *Coordinator) nextAssignment(w *WorkerInfo) (*Job, Range, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for {
		if !w.alive {
			return nil, Range{}, false
		}
		n := len(c.order)
		for i := 0; i < n; i++ {
			j := c.order[(c.rr+i)%n]
			if r, ok := j.takeRange(w.ID, c.cfg.RangeSize); ok {
				c.rr = (c.rr + i + 1) % n
				w.busy, w.jobID, w.rng = true, j.ID, r
				return j, r, true
			}
		}
		c.cond.Wait() // no running job: wait for a new job or for death
	}
}

func (c *Coordinator) clearAssignment(w *WorkerInfo, completed bool) {
	c.mu.Lock()
	w.busy, w.jobID = false, ""
	if completed {
		w.rangesDone++
	}
	c.mu.Unlock()
}

// runWorker is the coordinator-side loop for one worker: it keeps giving the
// worker ranges until the worker dies.
func (c *Coordinator) runWorker(w *WorkerInfo) {
	defer w.conn.Close()
	for {
		job, r, ok := c.nextAssignment(w)
		if !ok {
			return
		}
		res, checked, err := c.search(w, job, r)

		switch {
		case err == nil && res.GetFound():
			c.clearAssignment(w, true)
			if ok, others := job.finish(StatusFound, res.GetNonce(), res.GetHash(), w.ID); ok {
				log.Printf("job %s FOUND by %s: nonce=%d hash=%s -> cancelling %d other search(es)",
					job.ID, w.ID, res.GetNonce(), res.GetHash(), others)
			}

		case err == nil: // range finished, no solution
			job.rangeDone(w.ID)
			c.clearAssignment(w, true)
			log.Printf("job %s: %s finished range [%d, %d) - no solution (%d nonces)", job.ID, w.ID, r.Start, r.End, checked)

		case job.ctx.Err() != nil: // job finished or cancelled while we searched
			job.release(w.ID)
			c.clearAssignment(w, false)

		default: // worker failed or was declared dead -> re-assign its range
			c.clearAssignment(w, false)
			if job.requeue(w.ID, r) {
				log.Printf("job %s: search of range [%d, %d) on %s FAILED (%v) -> range will be re-assigned",
					job.ID, r.Start, r.End, w.ID, shortErr(err))
			}
			if w.ctx.Err() == nil {
				c.markDead(w, "Search RPC failed: "+shortErr(err))
			}
			c.mu.Lock()
			c.cond.Broadcast() // another worker may be idle
			c.mu.Unlock()
		}
	}
}

// search runs one Search RPC. The call context is cancelled when the
// job finishes or is cancelled, or when the worker is declared dead.
func (c *Coordinator) search(w *WorkerInfo, job *Job, r Range) (*pb.Result, uint64, error) {
	ctx, cancel := context.WithCancel(job.ctx)
	defer cancel()
	stop := context.AfterFunc(w.ctx, cancel)
	defer stop()

	log.Printf("job %s: assigning range [%d, %d) to %s", job.ID, r.Start, r.End, w.ID)
	stream, err := w.client.Search(ctx, &pb.SearchRequest{
		JobId: job.ID, Data: job.Data, Difficulty: int32(job.Difficulty), Start: r.Start, End: r.End,
	})
	if err != nil {
		return nil, 0, err
	}
	var last uint64 // nonces of this range already added to the job total
	for {
		upd, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil, last, errors.New("stream ended without a result")
		}
		if err != nil {
			return nil, last, err
		}
		switch u := upd.Update.(type) {
		case *pb.SearchUpdate_Progress:
			if n := u.Progress.GetChecked(); n > last {
				job.checked.Add(n - last)
				last = n
			}
		case *pb.SearchUpdate_Result:
			if n := u.Result.GetChecked(); n > last {
				job.checked.Add(n - last)
				last = n
			}
			return u.Result, last, nil
		}
	}
}

func shortErr(err error) string {
	if s, ok := status.FromError(err); ok {
		msg := s.Message()
		if i := strings.Index(msg, ":"); i > 0 && len(msg) > 60 {
			msg = msg[:i]
		}
		return s.Code().String() + ": " + msg
	}
	return err.Error()
}

// WorkerView is the JSON representation of a worker for GET /workers.
type WorkerView struct {
	WorkerID        string `json:"worker_id"`
	Address         string `json:"address"`
	Alive           bool   `json:"alive"`
	DeathReason     string `json:"death_reason,omitempty"`
	LastHeartbeatMs int64  `json:"last_heartbeat_ms_ago"`
	RangesCompleted int    `json:"ranges_completed"`
	Assignment      *struct {
		JobID string `json:"job_id"`
		Range Range  `json:"range"`
	} `json:"assignment"`
}

func (c *Coordinator) Workers() []WorkerView {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := []WorkerView{}
	for _, w := range c.wOrder {
		v := WorkerView{WorkerID: w.ID, Address: w.Addr, Alive: w.alive, DeathReason: w.deathReason,
			LastHeartbeatMs: time.Since(w.lastHeartbeat).Milliseconds(), RangesCompleted: w.rangesDone}
		if w.busy {
			v.Assignment = &struct {
				JobID string `json:"job_id"`
				Range Range  `json:"range"`
			}{w.jobID, w.rng}
		}
		out = append(out, v)
	}
	sort.SliceStable(out, func(a, b int) bool { return out[a].Alive && !out[b].Alive })
	return out
}
