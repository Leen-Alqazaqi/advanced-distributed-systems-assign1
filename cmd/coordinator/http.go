package main

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"
)

//go:embed index.html
var indexHTML []byte

// routes builds the REST API (Go 1.22+ method and path patterns).
func (c *Coordinator) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /jobs", c.handleSubmit)
	mux.HandleFunc("GET /jobs", c.handleList)
	mux.HandleFunc("GET /jobs/{id}", c.handleGet)
	mux.HandleFunc("GET /jobs/{id}/events", c.handleEvents)
	mux.HandleFunc("DELETE /jobs/{id}", c.handleCancel)
	mux.HandleFunc("GET /workers", c.handleWorkers)
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) { // bonus web page
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(indexHTML)
	})
	return logRequests(mux)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

// POST /jobs  {"data": "hello", "difficulty": 5}  ->  202 {"job_id": "..."}
func (c *Coordinator) handleSubmit(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Data       *string `json:"data"`
		Difficulty *int    `json:"difficulty"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	switch {
	case req.Data == nil:
		writeError(w, http.StatusBadRequest, `missing field "data"`)
		return
	case *req.Data == "":
		writeError(w, http.StatusBadRequest, `"data" must not be empty`)
		return
	case req.Difficulty == nil:
		writeError(w, http.StatusBadRequest, `missing field "difficulty"`)
		return
	case *req.Difficulty < 1 || *req.Difficulty > 8:
		writeError(w, http.StatusBadRequest, fmt.Sprintf(`"difficulty" must be between 1 and 8, got %d`, *req.Difficulty))
		return
	}
	j := c.AddJob(*req.Data, *req.Difficulty)
	w.Header().Set("Location", "/jobs/"+j.ID)
	writeJSON(w, http.StatusAccepted, map[string]string{"job_id": j.ID})
}

func (c *Coordinator) handleList(w http.ResponseWriter, r *http.Request) {
	out := []JobView{}
	for _, j := range c.Jobs() {
		out = append(out, j.View())
	}
	writeJSON(w, http.StatusOK, out)
}

func (c *Coordinator) lookup(w http.ResponseWriter, r *http.Request) (*Job, bool) {
	j, ok := c.GetJob(r.PathValue("id"))
	if !ok {
		writeError(w, http.StatusNotFound, "job "+r.PathValue("id")+" not found")
	}
	return j, ok
}

func (c *Coordinator) handleGet(w http.ResponseWriter, r *http.Request) {
	if j, ok := c.lookup(w, r); ok {
		writeJSON(w, http.StatusOK, j.View())
	}
}

// DELETE /jobs/{id}: cancel a running job. 409 if it already finished.
func (c *Coordinator) handleCancel(w http.ResponseWriter, r *http.Request) {
	j, ok := c.lookup(w, r)
	if !ok {
		return
	}
	if !c.CancelJob(j) {
		writeError(w, http.StatusConflict, fmt.Sprintf("job %s already finished with status %s", j.ID, j.Status()))
		return
	}
	writeJSON(w, http.StatusOK, j.View())
}

func (c *Coordinator) handleWorkers(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, c.Workers())
}

// GET /jobs/{id}/events: Server-Sent Events stream of the job's progress.
func (c *Coordinator) handleEvents(w http.ResponseWriter, r *http.Request) {
	j, ok := c.lookup(w, r)
	if !ok {
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming not supported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)

	id := 0
	send := func(ev Event) {
		id++
		data, _ := json.Marshal(ev.Job)
		fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", id, ev.Name, data)
		flusher.Flush()
	}

	ch, running := j.subscribe()
	if !running { // already finished: send the final state and close
		v := j.View()
		name := "found"
		if v.Status == StatusCancelled {
			name = "cancelled"
		}
		send(Event{Name: name, Job: v})
		return
	}
	defer j.unsubscribe(ch)
	send(Event{Name: "status", Job: j.View()})

	keepAlive := time.NewTicker(15 * time.Second)
	defer keepAlive.Stop()
	for {
		select {
		case ev, open := <-ch:
			if !open {
				return
			}
			send(ev)
			if ev.Name == "found" || ev.Name == "cancelled" {
				return // final event sent, close the stream
			}
		case <-keepAlive.C:
			fmt.Fprint(w, ": keep-alive\n\n")
			flusher.Flush()
		case <-r.Context().Done(): // client disconnected
			return
		}
	}
}

// request logging

type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (s *statusRecorder) WriteHeader(code int) { s.code = code; s.ResponseWriter.WriteHeader(code) }
func (s *statusRecorder) Flush() {
	if f, ok := s.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w, code: 200}
		start := time.Now()
		next.ServeHTTP(rec, r)
		if r.URL.Path == "/" || bytes.HasSuffix([]byte(r.URL.Path), []byte("/favicon.ico")) {
			return
		}
		log.Printf("HTTP %s %s -> %d (%v)", r.Method, r.URL.Path, rec.code, time.Since(start).Round(time.Millisecond))
	})
}
