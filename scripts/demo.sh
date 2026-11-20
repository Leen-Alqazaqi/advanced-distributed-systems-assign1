#!/usr/bin/env bash
# Demo of Part 2 and Part 4, one screen at a time (used for the report screenshots).
# Run from the project folder:   bash scripts/demo.sh
# After each screen press Enter to continue.
cd "$(dirname "$0")/.." || exit 1
P=$PWD
export PATH="$P/bin:$PATH"
API=localhost:8080
O=$P/test-output; mkdir -p "$O"
chmod +x "$P"/bin/* 2>/dev/null
next() { read -r -p "" _ < /dev/tty; clear; }   # wait for Enter, then clear the screen
show() { printf '\033[1;32m$\033[0m \033[1m%s\033[0m\n' "$1"; bash -c "$1"; echo; }
cleanup() {
  pkill -CONT -f "$P/bin/worker" 2>/dev/null; pkill -f "$P/bin/worker" 2>/dev/null
  pkill -f "$P/bin/coordinator" 2>/dev/null; pkill -x stock-server 2>/dev/null
  for _ in $(seq 50); do pgrep -f "$P/bin/" >/dev/null || break; sleep 0.1; done
}
start_coord() {
  "$P/bin/coordinator" "$@" > coordinator.log 2>&1 &
  for _ in $(seq 50); do curl -s -o /dev/null $API/jobs && return; sleep 0.1; done
}
start_workers() { "$P/bin/worker" -count "$2" > "$1.log" 2>&1 & echo $!; }
wait_workers() { for _ in $(seq 50); do [ "$(curl -s $API/workers | jq '[.[]|select(.alive)]|length')" -ge "$1" ] && return; sleep 0.1; done; }
wait_done() { curl -sN $API/jobs/$1/events > /dev/null; }
last_job() { curl -s $API/jobs | jq -r '.[-1].job_id'; }
trap cleanup EXIT
cleanup; clear

# ============================ Part 2 ============================
D=$O/part2; mkdir -p "$D"; cd "$D"
stock-server -addr :50052 > server.log 2>&1 &
sleep 1
show 'stock-client quote AAPL'
show 'stock-client quote XYZ'
next
show 'stock-client watch -n 4 -every 500 AAPL TSLA NVDA'
next
show 'stock-client orders'
next
show 'timeout -s INT 1.6 stock-client watch -n 0 -every 300 MSFT    # Ctrl+C after 1.6 s'
sleep 0.5
next
show 'cat server.log'
next
cleanup

# ============================ Test 1 ============================
D=$O/t1; mkdir -p "$D"; cd "$D"
start_coord; start_workers workers 2 >/dev/null; wait_workers 2
show "curl -s -i -X POST localhost:8080/jobs -d '{\"data\":\"ENCS5324\",\"difficulty\":6}'"
ID=$(last_job); sleep 0.5
show "curl -s localhost:8080/jobs/$ID | jq -c ."
show "curl -N localhost:8080/jobs/$ID/events"
next
show "curl -s localhost:8080/jobs/$ID"
N=$(curl -s $API/jobs/$ID | jq .nonce)
show "echo -n 'ENCS5324$N' | sha256sum"
next
show "curl -s localhost:8080/jobs | jq -c '.[]'"
show "curl -s localhost:8080/workers | jq -c '.[]'"
next
show 'head -8 coordinator.log'
show 'grep -A1 FOUND coordinator.log | head -2'
next
show 'head -4 workers.log'
show 'grep -E "FOUND|STOPPED" workers.log'
next
cleanup

# ============================ Test 2 ============================
D=$O/t2; mkdir -p "$D"; cd "$D"
start_coord; start_workers workers 2 >/dev/null; wait_workers 2
echo "difficulty,nonce,hash,elapsed_ms,nonces_checked" > results.csv
for d in 4 5 6; do
  show "curl -s -X POST localhost:8080/jobs -d '{\"data\":\"hello\",\"difficulty\":$d}'"
  ID=$(last_job); wait_done $ID
  curl -s $API/jobs/$ID | jq -r '[.difficulty,.nonce,.hash,.elapsed_ms,.nonces_checked]|@csv' | tr -d '"' >> results.csv
  show "curl -s localhost:8080/jobs/$ID | jq -c '{difficulty, status, nonce, hash, elapsed_ms}'"
  N=$(curl -s $API/jobs/$ID | jq .nonce)
  show "echo -n 'hello$N' | sha256sum"
done
next
cleanup

# ============================ Test 3 (scalability) ============================
D=$O/t3; mkdir -p "$D"; cd "$D"
echo "difficulty,range_size,workers,data,nonce,elapsed_ms" > results.csv
echo "Running the scalability test (1, 2, 4, 8 workers) ..."
run_scal() {
  local diff=$1 rs=$2; shift 2
  for W in 1 2 4 8; do
    start_coord -range $rs; start_workers workers-$diff-$W $W >/dev/null; wait_workers $W
    for s in "$@"; do
      curl -s -X POST $API/jobs -d "{\"data\":\"$s\",\"difficulty\":$diff}" >/dev/null
      ID=$(last_job); wait_done $ID
      curl -s $API/jobs/$ID | jq -r --arg w $W --arg rs $rs '[.difficulty,($rs|tonumber),($w|tonumber),.data,.nonce,.elapsed_ms]|@csv' | tr -d '"' >> results.csv
    done
    echo "  d=$diff with $W worker(s): done"
    cleanup
  done
}
run_scal 5 100000 block-1 block-2 block-3 block-4 block-5 block-6 block-7 block-8
run_scal 6 1000000 ENCS5324 proof-of-work fault-tolerance
show "nproc; lscpu | grep 'Model name'"
SUMMARY=$(cat <<'EOS'
awk -F, 'NR>1{k=$1" "$3; s[k]+=$6; c[k]++} END{for(k in s){split(k,a," "); printf "d=%s  workers=%s  mean time=%d ms\n", a[1], a[2], s[k]/c[k]}}' results.csv | sort -V
EOS
)
show "$SUMMARY"
next

# ============================ Test 4 ============================
D=$O/t4; mkdir -p "$D"; cd "$D"
start_coord; start_workers workers 4 >/dev/null; wait_workers 4
show 'for d in birzeit nonce-search proof-of-work; do curl -s -X POST localhost:8080/jobs -d "{\"data\":\"$d\",\"difficulty\":6}" & done; wait'
sleep 0.3
show "curl -s localhost:8080/workers | jq -c '.[] | {worker_id, assignment}'"
for id in $(curl -s $API/jobs | jq -r '.[].job_id'); do wait_done $id; done
show "curl -s localhost:8080/jobs | jq -c '.[] | {job_id, data, status, nonce, elapsed_ms}'"
for s in birzeit nonce-search proof-of-work; do
  N=$(curl -s $API/jobs | jq -r --arg s $s '.[]|select(.data==$s)|.nonce')
  show "echo -n '$s$N' | sha256sum"
done
next
show "grep -v HTTP coordinator.log | sed -n '2,22p'"
show "grep 'FOUND by' coordinator.log"
next
cleanup

# ============================ Test 5 ============================
D=$O/t5; mkdir -p "$D"; cd "$D"
start_coord; start_workers workerA 1 >/dev/null; start_workers workerB 1 >/dev/null; wait_workers 2
show "curl -s -X POST localhost:8080/jobs -d '{\"data\":\"cancel-me\",\"difficulty\":8}'"
ID=$(last_job)
curl -sN $API/jobs/$ID/events > sse.txt & SSE=$!
sleep 2
show "curl -s localhost:8080/jobs/$ID | jq -c '{status, nonces_checked, active_searches}'"
show "curl -s -i -X DELETE localhost:8080/jobs/$ID"
sleep 0.3
show "curl -s localhost:8080/workers | jq -c '.[] | {worker_id, alive, assignment}'"
wait $SSE
next
show 'tail -4 sse.txt     # the SSE stream that was open during the DELETE'
show 'grep -h CANCELLED coordinator.log'
show 'grep -h STOPPED workerA.log workerB.log'
next
cleanup

# ============================ Test 6 ============================
D=$O/t6; mkdir -p "$D"; cd "$D"
start_coord
PA=$(start_workers workerA 1); PB=$(start_workers workerB 1); PC=$(start_workers workerC 1); PD=$(start_workers workerD 1)
wait_workers 4
show "curl -s -X POST localhost:8080/jobs -d '{\"data\":\"hello\",\"difficulty\":7}'"
ID=$(last_job)
curl -sN $API/jobs/$ID/events > sse.txt & SSE=$!
sleep 1.5
show "curl -s localhost:8080/workers | jq -c '.[] | {worker_id, alive, assignment}'"
show "kill -9 $PB       # crash worker process B in the middle of its search"
sleep 1.5
show "kill -STOP $PC    # freeze worker process C: it stops sending heartbeats"
sleep 4.5
show "curl -s localhost:8080/workers | jq -c '.[] | {worker_id, alive, death_reason}'"
show "kill -CONT $PC    # unfreeze C: it learns it was declared dead and registers again"
wait $SSE
next
show "curl -s localhost:8080/jobs/$ID | jq '{status, nonce, hash, found_by, elapsed_ms, ranges_reassigned}'"
N=$(curl -s $API/jobs/$ID | jq .nonce)
show "echo -n 'hello$N' | sha256sum"
sleep 1
show "curl -s localhost:8080/workers | jq -c '.[] | {worker_id, alive}'"
next
R=$(grep FAILED coordinator.log | grep -o 'range \[[0-9]*' | grep -o '[0-9]*' | paste -sd'|')
show 'grep -E "registered|DEAD|FAILED|FOUND" coordinator.log | grep -v HTTP'
show "grep -E 'assigning range \\[($R),' coordinator.log"
show 'grep -E "registered|registering" workerC.log'
next
cleanup

# ============================ Test 7 ============================
D=$O/t7; mkdir -p "$D"; cd "$D"
start_coord; start_workers workers 2 >/dev/null; wait_workers 2
W="-w '  -> HTTP %{http_code}\n'"
show "curl -s $W -X POST localhost:8080/jobs -d '{\"difficulty\":5}'"
show "curl -s $W -X POST localhost:8080/jobs -d '{\"data\":\"\",\"difficulty\":5}'"
show "curl -s $W -X POST localhost:8080/jobs -d '{\"data\":\"hello\"}'"
show "curl -s $W -X POST localhost:8080/jobs -d '{\"data\":\"hello\",\"difficulty\":0}'"
show "curl -s $W -X POST localhost:8080/jobs -d '{\"data\":\"hello\",\"difficulty\":9}'"
next
show "curl -s $W -X POST localhost:8080/jobs -d 'this is not json'"
show "curl -s $W localhost:8080/jobs/doesnotexist"
show "curl -s $W -X DELETE localhost:8080/jobs/doesnotexist"
show "curl -s -X POST localhost:8080/jobs -d '{\"data\":\"hello\",\"difficulty\":3}'"
ID=$(last_job); wait_done $ID
show "curl -s $W -X DELETE localhost:8080/jobs/$ID     # job already FOUND"
next
cleanup

# ============================ Bonus web page ============================
D=$O/web; mkdir -p "$D"; cd "$D"
start_coord; start_workers workers 2 >/dev/null; wait_workers 2
echo "Coordinator running with 2 workers: open http://localhost:8080/"
echo "(press Enter to stop)"
next
echo "All done."
