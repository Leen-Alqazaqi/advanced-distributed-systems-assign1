package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"sync"
	"sync/atomic"
	"time"
)

type JobStatus string

const (
	StatusRunning   JobStatus = "RUNNING"
	StatusFound     JobStatus = "FOUND"
	StatusCancelled JobStatus = "CANCELLED"
)

// Range is a half-open nonce range [Start, End).
type Range struct {
	Start uint64 `json:"start"`
	End   uint64 `json:"end"`
}

// Event is one Server-Sent Event sent to subscribers of a job.
type Event struct {
	Name string  // "status", "progress", "found" or "cancelled"
	Job  JobView // snapshot of the job when the event was created
}

// Job is one proof-of-work search submitted through the REST API.
type Job struct {
	ID         string
	Data       string
	Difficulty int
	Created    time.Time

	// ctx is cancelled when the job finishes (FOUND or CANCELLED).
	// Every Search RPC of this job uses a context derived from ctx, so
	// cancelling it stops the searches on all workers.
	ctx    context.Context
	cancel context.CancelFunc

	checked atomic.Uint64 // total nonces checked by all workers

	mu       sync.Mutex
	status   JobStatus
	finished time.Time
	nonce    uint64
	hash     string
	foundBy  string

	next        uint64           // start of the next never-assigned range
	pending     []Range          // ranges that must be re-assigned (failed workers)
	active      map[string]Range // workerID -> range it is searching now
	rangesDone  int
	reassigned  int
	subscribers map[chan Event]struct{}
}

func newJob(data string, difficulty int) *Job {
	b := make([]byte, 4)
	rand.Read(b)
	ctx, cancel := context.WithCancel(context.Background())
	return &Job{
		ID: hex.EncodeToString(b), Data: data, Difficulty: difficulty, Created: time.Now(),
		ctx: ctx, cancel: cancel, status: StatusRunning,
		active: map[string]Range{}, subscribers: map[chan Event]struct{}{},
	}
}

// takeRange gives the next range to a worker: first any range that has to be
// re-assigned, otherwise the next unassigned range. Caller holds no lock.
func (j *Job) takeRange(workerID string, size uint64) (Range, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.status != StatusRunning {
		return Range{}, false
	}
	var r Range
	if n := len(j.pending); n > 0 {
		r, j.pending = j.pending[0], j.pending[1:]
	} else {
		r = Range{j.next, j.next + size}
		j.next += size
	}
	j.active[workerID] = r
	return r, true
}

// rangeDone is called when a worker finished its range without a solution.
func (j *Job) rangeDone(workerID string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	delete(j.active, workerID)
	j.rangesDone++
}

// requeue puts the range of a failed worker back so another worker gets it.
func (j *Job) requeue(workerID string, r Range) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	delete(j.active, workerID)
	if j.status != StatusRunning {
		return false
	}
	j.pending = append(j.pending, r)
	j.reassigned++
	return true
}

func (j *Job) release(workerID string) {
	j.mu.Lock()
	delete(j.active, workerID)
	j.mu.Unlock()
}

// finish moves the job to FOUND or CANCELLED exactly once. It cancels the
// job context (which stops every worker search of this job) and sends the
// final event to all SSE subscribers. It returns false if the job had
// already finished.
func (j *Job) finish(st JobStatus, nonce uint64, hash, by string) (bool, int) {
	j.mu.Lock()
	if j.status != StatusRunning {
		j.mu.Unlock()
		return false, 0
	}
	j.status, j.finished = st, time.Now()
	j.nonce, j.hash, j.foundBy = nonce, hash, by
	others := len(j.active)
	if st == StatusFound {
		others-- // the worker that found the nonce
	}
	j.mu.Unlock()

	j.cancel() // this stops all Search calls of the job

	ev := Event{Name: "cancelled", Job: j.View()}
	if st == StatusFound {
		ev.Name = "found"
	}
	j.mu.Lock()
	for ch := range j.subscribers {
		select { // never block while holding the lock
		case ch <- ev:
		default: // buffer full of old progress events: drop one, then send
			select {
			case <-ch:
			default:
			}
			select {
			case ch <- ev:
			default:
			}
		}
		close(ch)
	}
	j.subscribers = nil
	j.mu.Unlock()
	return true, others
}

// subscribe registers an SSE subscriber. If the job has already finished,
// ok is false and the caller only sends the final state.
func (j *Job) subscribe() (ch chan Event, ok bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.status != StatusRunning {
		return nil, false
	}
	ch = make(chan Event, 16)
	j.subscribers[ch] = struct{}{}
	return ch, true
}

func (j *Job) unsubscribe(ch chan Event) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if _, ok := j.subscribers[ch]; ok {
		delete(j.subscribers, ch)
		close(ch)
	}
}

// publishProgress sends a progress event to every subscriber (non-blocking).
func (j *Job) publishProgress() {
	v := j.View()
	j.mu.Lock()
	defer j.mu.Unlock()
	for ch := range j.subscribers {
		select {
		case ch <- Event{Name: "progress", Job: v}:
		default: // slow client: skip this update
		}
	}
}

// JobView is the JSON representation of a job.
type JobView struct {
	JobID            string    `json:"job_id"`
	Data             string    `json:"data"`
	Difficulty       int       `json:"difficulty"`
	Status           JobStatus `json:"status"`
	NoncesChecked    uint64    `json:"nonces_checked"`
	ElapsedMs        int64     `json:"elapsed_ms"`
	Nonce            *uint64   `json:"nonce,omitempty"`
	Hash             string    `json:"hash,omitempty"`
	FoundBy          string    `json:"found_by,omitempty"`
	ActiveSearches   int       `json:"active_searches"`
	RangesCompleted  int       `json:"ranges_completed"`
	RangesReassigned int       `json:"ranges_reassigned"`
	CreatedAt        time.Time `json:"created_at"`
}

func (j *Job) View() JobView {
	j.mu.Lock()
	defer j.mu.Unlock()
	end := time.Now()
	if j.status != StatusRunning {
		end = j.finished
	}
	v := JobView{
		JobID: j.ID, Data: j.Data, Difficulty: j.Difficulty, Status: j.status,
		NoncesChecked: j.checked.Load(), ElapsedMs: end.Sub(j.Created).Milliseconds(),
		ActiveSearches: len(j.active), RangesCompleted: j.rangesDone, RangesReassigned: j.reassigned,
		CreatedAt: j.Created,
	}
	if j.status == StatusFound {
		n := j.nonce
		v.Nonce, v.Hash, v.FoundBy = &n, j.hash, j.foundBy
	}
	return v
}

func (j *Job) Status() JobStatus {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.status
}
