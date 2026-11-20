#!/usr/bin/env bash
# Runs every Part 4 experiment and saves the terminal transcripts and logs.
# Usage: scripts/run_tests.sh [output-dir]      (binaries must be in ./bin)
set -u
B=${B:-$(pwd)/bin}
OUT=${1:-$(pwd)/test-output}
API=localhost:8080
mkdir -p "$OUT"

# stop every coordinator/worker (also ones started by hand) and wait for the ports to be free
cleanup() {
  pkill -CONT -f 'bin/worker' 2>/dev/null; pkill -f 'bin/worker' 2>/dev/null; pkill -f 'bin/coordinator' 2>/dev/null
  for _ in $(seq 50); do pgrep -f 'bin/(worker|coordinator)' > /dev/null || break; sleep 0.1; done
}
start_coord() {
  "$B/coordinator" "$@" > "$D/coordinator.log" 2>&1 &
  for _ in $(seq 50); do curl -s -o /dev/null $API/jobs && return; sleep 0.1; done
  echo "coordinator did not start:"; cat "$D/coordinator.log"; exit 1
}
# start_workers NAME COUNT -> starts one worker process with COUNT workers, prints its PID
start_workers() { "$B/worker" -count "$2" > "$D/$1.log" 2>&1 & echo $!; }
wait_workers() { for _ in $(seq 50); do [ "$(curl -s $API/workers | jq '[.[]|select(.alive)]|length')" -ge "$1" ] && return; sleep 0.1; done; }
# show CMD: print the command like a terminal, then run it
show() { echo "\$ $*"; bash -c "$*"; echo; }
submit() { curl -s -X POST $API/jobs -H 'Content-Type: application/json' -d "{\"data\":\"$1\",\"difficulty\":$2}" | jq -r .job_id; }
wait_done() { curl -sN $API/jobs/$1/events > /dev/null; }
# post_show DATA D: print the POST command and its response, set $ID
post_show() {
  echo "\$ curl -s -X POST $API/jobs -H 'Content-Type: application/json' -d '{\"data\":\"$1\",\"difficulty\":$2}'"
  R=$(curl -s -X POST $API/jobs -H 'Content-Type: application/json' -d "{\"data\":\"$1\",\"difficulty\":$2}")
  echo "$R"; echo; ID=$(echo "$R" | jq -r .job_id)
}
section() { echo; echo "############ $* ############"; }

# run only some tests: TESTS="4 5" scripts/run_tests.sh
TESTS=${TESTS:-"1 2 3 4 5 6 7"}
should() { [[ " $TESTS " == *" $1 "* ]]; }
trap cleanup EXIT
cleanup

# ---------------------------------------------------------------- Test 1
if should 1; then
section "Test 1: REST workflow"
D=$OUT/t1; mkdir -p $D
start_coord
start_workers workers 2 > /dev/null; wait_workers 2
{
  show "curl -s -i -X POST $API/jobs -H 'Content-Type: application/json' -d '{\"data\":\"ENCS5324\",\"difficulty\":6}'"
} > $D/1-submit.txt
ID=$(grep -o '"job_id": "[0-9a-f]*"' $D/1-submit.txt | cut -d'"' -f4)
sleep 0.6
show "curl -s $API/jobs/$ID" > $D/2-poll.txt
show "curl -N $API/jobs/$ID/events" > $D/3-sse.txt
show "curl -s $API/jobs/$ID" > $D/4-result.txt
{ show "curl -s $API/jobs"; show "curl -s $API/workers"; } > $D/5-list.txt
NONCE=$(jq -r '.nonce' < <(curl -s $API/jobs/$ID))
show "echo -n 'ENCS5324$NONCE' | sha256sum    # independent check of the hash" > $D/6-verify.txt
cleanup
fi

# ---------------------------------------------------------------- Test 2
if should 2; then
section "Test 2: difficulty 4, 5, 6"
D=$OUT/t2; mkdir -p $D
start_coord
start_workers workers 2 > /dev/null; wait_workers 2
echo "difficulty,nonce,hash,elapsed_ms,nonces_checked" > $D/results.csv
for d in 4 5 6; do
  { post_show hello $d; } >> $D/transcript.txt; wait_done $ID
  curl -s $API/jobs/$ID | jq -r '[.difficulty,.nonce,.hash,.elapsed_ms,.nonces_checked]|@csv' | tr -d '"' >> $D/results.csv
  { show "curl -s $API/jobs/$ID | jq '{difficulty, status, nonce, hash, elapsed_ms, nonces_checked}'"
    N=$(curl -s $API/jobs/$ID | jq .nonce)
    show "echo -n 'hello$N' | sha256sum"; } >> $D/transcript.txt
done
cleanup
fi

# ---------------------------------------------------------------- Test 3
if should 3; then
section "Test 3: scalability"
D=$OUT/t3; mkdir -p $D
echo "difficulty,range_size,workers,data,nonce,elapsed_ms" > $D/results.csv
run_scal() { # difficulty range-size data...
  local diff=$1 rs=$2; shift 2
  for W in 1 2 4 8; do
    start_coord -range $rs
    start_workers workers-$diff-$W $W > /dev/null; wait_workers $W
    for s in "$@"; do
      ID=$(submit $s $diff); wait_done $ID
      curl -s $API/jobs/$ID | jq -r --arg w $W --arg rs $rs '[.difficulty,($rs|tonumber),($w|tonumber),.data,.nonce,.elapsed_ms]|@csv' | tr -d '"' >> $D/results.csv
    done
    cp $D/coordinator.log $D/coordinator-$diff-$W.log
    cleanup
  done
}
run_scal 5 100000 block-1 block-2 block-3 block-4 block-5 block-6 block-7 block-8
run_scal 6 1000000 ENCS5324 proof-of-work fault-tolerance
fi

# ---------------------------------------------------------------- Test 4
if should 4; then
section "Test 4: three concurrent jobs"
PIDS=""; SSES=""
D=$OUT/t4; mkdir -p $D
start_coord
start_workers workers 4 > /dev/null; wait_workers 4
{
  echo '$ for d in birzeit nonce-search proof-of-work; do curl -s -X POST localhost:8080/jobs -d "{\"data\":\"$d\",\"difficulty\":6}" & done; wait'
  for s in birzeit nonce-search proof-of-work; do
    curl -s -X POST $API/jobs -d "{\"data\":\"$s\",\"difficulty\":6}" > $D/id-$s.json & PIDS="$PIDS $!"
  done; wait $PIDS
  cat $D/id-*.json; echo
} > $D/1-submit.txt
for s in birzeit nonce-search proof-of-work; do
  ID=$(jq -r .job_id $D/id-$s.json)
  curl -sN $API/jobs/$ID/events > $D/sse-$s.txt & SSES="$SSES $!"
done
sleep 0.8
show "curl -s $API/workers | jq -c '.[] | {worker_id, assignment}'" > $D/2-workers-during.txt
wait $SSES
show "curl -s $API/jobs | jq -c '.[] | {job_id, data, status, nonce, elapsed_ms}'" > $D/3-jobs.txt
for s in birzeit nonce-search proof-of-work; do
  N=$(curl -s $API/jobs | jq -r --arg s $s '.[]|select(.data==$s)|.nonce')
  show "echo -n '$s$N' | sha256sum"
done > $D/4-verify.txt
cleanup
fi

# ---------------------------------------------------------------- Test 5
if should 5; then
section "Test 5: cancellation"
D=$OUT/t5; mkdir -p $D
start_coord
start_workers workerA 1 > /dev/null; start_workers workerB 1 > /dev/null; wait_workers 2
{ post_show cancel-me 8; } > $D/1-cancel.txt
curl -sN $API/jobs/$ID/events > $D/sse.txt &
SSE=$!
sleep 2
{ show "curl -s $API/jobs/$ID | jq -c '{status, nonces_checked, active_searches}'"
  show "curl -s -i -X DELETE $API/jobs/$ID"
  sleep 0.3
  show "curl -s $API/workers | jq -c '.[] | {worker_id, alive, assignment}'"
} >> $D/1-cancel.txt
wait $SSE
cleanup
fi

# ---------------------------------------------------------------- Test 6
if should 6; then
section "Test 6: fault tolerance"
D=$OUT/t6; mkdir -p $D
start_coord
PA=$(start_workers workerA 1); PB=$(start_workers workerB 1); PC=$(start_workers workerC 1); PD=$(start_workers workerD 1)
wait_workers 4
{ post_show hello 7; } > $D/1-actions.txt
curl -sN $API/jobs/$ID/events > $D/sse.txt &
SSE=$!
{
  sleep 1.5
  show "curl -s $API/workers | jq -c '.[] | {worker_id, alive, assignment}'"
  echo "\$ kill -9 $PB      # crash worker process B in the middle of its search"
  kill -9 $PB; echo
  sleep 1.5
  echo "\$ kill -STOP $PC   # freeze worker process C: it stops sending heartbeats"
  kill -STOP $PC; echo
  sleep 4.5
  show "curl -s $API/workers | jq -c '.[] | {worker_id, alive, death_reason, assignment}'"
  echo "\$ kill -CONT $PC   # unfreeze C: it learns it was declared dead and registers again"
  kill -CONT $PC; echo
} >> $D/1-actions.txt
wait $SSE
{ show "curl -s $API/jobs/$ID | jq '{status, nonce, hash, found_by, elapsed_ms, ranges_reassigned}'"
  N=$(curl -s $API/jobs/$ID | jq .nonce)
  show "echo -n 'hello$N' | sha256sum"
  sleep 1
  show "curl -s $API/workers | jq -c '.[] | {worker_id, alive, death_reason}'"
} > $D/2-result.txt
cleanup
fi

# ---------------------------------------------------------------- Test 7
if should 7; then
section "Test 7: error handling"
D=$OUT/t7; mkdir -p $D
start_coord
start_workers workers 2 > /dev/null; wait_workers 2
W="-w '  -> HTTP %{http_code}\n'"
{
  show "curl -s $W -X POST $API/jobs -d '{\"difficulty\":5}'                  # missing data"
  show "curl -s $W -X POST $API/jobs -d '{\"data\":\"\",\"difficulty\":5}'       # empty data"
  show "curl -s $W -X POST $API/jobs -d '{\"data\":\"hello\"}'                  # missing difficulty"
  show "curl -s $W -X POST $API/jobs -d '{\"data\":\"hello\",\"difficulty\":0}'  # difficulty too small"
  show "curl -s $W -X POST $API/jobs -d '{\"data\":\"hello\",\"difficulty\":9}'  # difficulty too large"
  show "curl -s $W -X POST $API/jobs -d 'this is not json'                     # invalid JSON"
  show "curl -s $W $API/jobs/doesnotexist                                      # unknown job ID"
  show "curl -s $W -X DELETE $API/jobs/doesnotexist                            # cancel unknown job"
  post_show hello 3; wait_done $ID
  show "curl -s $API/jobs/$ID | jq -c '{status, nonce}'"
  show "curl -s $W -X DELETE $API/jobs/$ID                                     # cancel a FOUND job"
} > $D/1-errors.txt
cleanup
fi

echo; echo "All tests finished. Output in $OUT"
