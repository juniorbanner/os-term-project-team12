#!/usr/bin/env bash
# tests/run_tests.sh - Team 12 self-check. Runs the course's 13 tests on 127.0.0.1.
#
# Usage:   tests/run_tests.sh        run all tests
#          tests/run_tests.sh 5      run only test 5 (on a fresh server and worker)
#
# What it does: rebuilds with "make clean && make", starts its own server and
# worker, runs each test with the exact commands from the plan, and prints
# PASS or FAIL for each. Program output is saved in tests/logs/.
# Owner: Sardor.

cd "$(dirname "$0")/.." || exit 1

PORT=5000
HOST=127.0.0.1
LOGDIR=tests/logs
ONLY=${1:-all}

PASSED=0
FAILED=0
SERVER_PID=
WORKER_PID=

# ---------------------------------------------------------------- helpers

pass() { echo "PASS  test $1: $2"; PASSED=$((PASSED + 1)); }
fail() { echo "FAIL  test $1: $2"; FAILED=$((FAILED + 1)); }

# The client, with a 5-second limit so a broken server can't freeze the script.
# Its error messages go to tests/logs/client_errors.log to keep this screen clean.
C() { timeout 5 ./client "$HOST" "$PORT" "$@" 2>>"$LOGDIR/client_errors.log"; }

# Should this test run? (all tests, or only the one given on the command line)
want() { [ "$ONLY" = all ] || [ "$ONLY" = "$1" ]; }

# Is this process running? (a finished child that was not collected yet counts as not running)
alive() {
    local s
    s=$(ps -o stat= -p "$1" 2>/dev/null)
    [ -n "$s" ] && [[ $s != Z* ]]
}

stop_all() {
    pkill -x worker 2>/dev/null
    pkill -x server 2>/dev/null
    sleep 0.5
    pkill -9 -x worker 2>/dev/null
    pkill -9 -x server 2>/dev/null
    pkill -xf "sleep 77" 2>/dev/null
    [ -n "$SERVER_PID" ] && wait "$SERVER_PID" 2>/dev/null
    [ -n "$WORKER_PID" ] && wait "$WORKER_PID" 2>/dev/null
    SERVER_PID=
    WORKER_PID=
}

start_server() {
    ./server "$PORT" >>"$LOGDIR/server.log" 2>&1 &
    SERVER_PID=$!
    sleep 0.5
}

start_worker() {   # $1 = K
    ./worker "$HOST" "$PORT" "$1" >>"$LOGDIR/worker.log" 2>&1 &
    WORKER_PID=$!
    sleep 0.5
}

# Kill old programs, delete jobs.log and out/, start a new server and worker.
fresh_start() {    # $1 = K
    stop_all
    rm -rf jobs.log out
    : >"$LOGDIR/server.log"
    : >"$LOGDIR/worker.log"
    start_server
    start_worker "$1"
}

fd_count() { ls "/proc/$1/fd" 2>/dev/null | wc -l; }

is_id() { [[ $1 =~ ^T12-[0-9]+$ ]]; }

trap 'echo; echo "Stopped."; stop_all; exit 130' INT

# ---------------------------------------------------------------- build

mkdir -p "$LOGDIR"
echo "== Building: make clean && make =="
if ! { make clean && make; } >"$LOGDIR/build.log" 2>&1; then
    echo "FAIL  build: make failed, see $LOGDIR/build.log"
    exit 1
fi
echo "Build OK"
echo

# ---------------------------------------------------------------- tests 1 to 12
# Tests 1 to 12 share one server and one worker with K = 1, like the official run.

if [ "$ONLY" = all ] || { [ "$ONLY" -ge 1 ] && [ "$ONLY" -le 12 ]; } 2>/dev/null; then
    fresh_start 1
fi

# Test 1: make; ./server 5000 &; ./worker 127.0.0.1 5000 1 &
if want 1; then
    if alive "$SERVER_PID" && alive "$WORKER_PID" \
       && grep -qx "server: listening on port $PORT" "$LOGDIR/server.log" \
       && grep -qx "worker: connected to $HOST:$PORT, K=1" "$LOGDIR/worker.log"; then
        pass 1 "server and worker running, both start lines printed"
    else
        fail 1 "server or worker not running, or a start line is missing (see $LOGDIR/server.log and worker.log)"
    fi
fi

# Test 2: submit "echo hello" 10; 2 s later status and fetch
if want 2; then
    id=$(C submit "echo hello" 10 | head -n 1)
    sleep 2
    st=$(C status "$id" | head -n 1)
    out=$(C fetch "$id")
    if is_id "$id" && [ "$st" = "$id DONE 0" ] && [ "$out" = "hello" ]; then
        pass 2 "echo hello: '$st', output 'hello'"
    else
        fail 2 "id='$id' status='$st' output='$out'"
    fi
fi

# Test 3: submit "exit 3" and "ls /nonexistent"; status and fetch of both
if want 3; then
    a=$(C submit "exit 3" 10 | head -n 1)
    b=$(C submit "ls /nonexistent" 10 | head -n 1)
    sleep 2
    sa=$(C status "$a" | head -n 1)
    sb=$(C status "$b" | head -n 1)
    fa=$(C fetch "$a")
    fb=$(C fetch "$b")
    if [ "$sa" = "$a DONE 3" ] && [ "$sb" = "$b DONE 2" ] && [[ $fb == *"No such file"* ]]; then
        pass 3 "exit 3 gives DONE 3; ls gives DONE 2 with 'No such file'"
    else
        fail 3 "status A='$sa' status B='$sb' output B='$fb'"
    fi
fi

# Test 4: submit "sleep 100" 2; 4 s later status; pgrep -xf "sleep 100"
if want 4; then
    id=$(C submit "sleep 100" 2 | head -n 1)
    sleep 4
    st=$(C status "$id" | head -n 1)
    left=$(pgrep -xf "sleep 100" | wc -l)
    if [ "$st" = "$id KILLED TIMEOUT" ] && [ "$left" -eq 0 ]; then
        pass 4 "timeout: '$st', nothing left running"
    else
        fail 4 "status='$st', 'sleep 100' processes still running: $left"
    fi
    pkill -9 -xf "sleep 100" 2>/dev/null
fi

# Test 5: submit "sleep 30" 60; 1 s later status; cancel; status; pgrep
if want 5; then
    id=$(C submit "sleep 30" 60 | head -n 1)
    sleep 1
    s1=$(C status "$id" | head -n 1)
    cc=$(C cancel "$id" | head -n 1)
    s2=$(C status "$id" | head -n 1)
    sleep 0.5
    left=$(pgrep -xf "sleep 30" | wc -l)
    if [ "$s1" = "$id RUNNING" ] && [ "$cc" = "$id CANCELLED" ] && [ "$s2" = "$id CANCELLED" ] && [ "$left" -eq 0 ]; then
        pass 5 "cancel stops a running job"
    else
        fail 5 "before='$s1' cancel='$cc' after='$s2' still running: $left"
    fi
    pkill -9 -xf "sleep 30" 2>/dev/null
fi

# Test 6: K = 1, three "sleep 3" jobs back to back; pgrep every 0.5 s
if want 6; then
    ids=()
    for i in 1 2 3; do ids+=("$(C submit "sleep 3" 10 | head -n 1)"); done
    max=0
    all_done=no
    if is_id "${ids[0]}" && is_id "${ids[1]}" && is_id "${ids[2]}"; then
        for t in $(seq 1 24); do                      # 24 x 0.5 s = 12 s
            n=$(pgrep -xf "sleep 3" | wc -l)
            [ "$n" -gt "$max" ] && max=$n
            done_n=0
            for id in "${ids[@]}"; do
                [ "$(C status "$id" | head -n 1)" = "$id DONE 0" ] && done_n=$((done_n + 1))
            done
            if [ "$done_n" -eq 3 ]; then all_done=yes; break; fi
            sleep 0.5
        done
    fi
    if [ "$max" -le 1 ] && [ "$all_done" = yes ]; then
        pass 6 "never more than 1 running, all three DONE 0 within 12 s"
    else
        fail 6 "ids='${ids[*]}' most running at once=$max all DONE 0 in 12 s=$all_done"
    fi
fi

# Test 7: 8 clients in the same second, each submit "sleep 2" 10
if want 7; then
    rm -f "$LOGDIR"/t7_*.txt
    t0=$(date +%s.%N)
    pids=()
    for i in 1 2 3 4 5 6 7 8; do
        (C submit "sleep 2" 10 >"$LOGDIR/t7_$i.txt") &
        pids+=($!)
    done
    wait "${pids[@]}"
    t1=$(date +%s.%N)
    took=$(awk -v a="$t0" -v b="$t1" 'BEGIN { printf "%.1f", b - a }')
    ids=$(cat "$LOGDIR"/t7_*.txt 2>/dev/null | head -n 8 | grep -E '^T12-[0-9]+$' | sort -u)
    count=$(echo "$ids" | grep -c 'T12-')
    all_done=no
    if [ "$count" -eq 8 ]; then
        for t in $(seq 1 50); do                      # 50 x 0.5 s = 25 s
            done_n=0
            for id in $ids; do
                [ "$(C status "$id" | head -n 1)" = "$id DONE 0" ] && done_n=$((done_n + 1))
            done
            if [ "$done_n" -eq 8 ]; then all_done=yes; break; fi
            sleep 0.5
        done
    fi
    fast=$(awk -v s="$took" 'BEGIN { print (s <= 2.0) ? "yes" : "no" }')
    if [ "$count" -eq 8 ] && [ "$fast" = yes ] && [ "$all_done" = yes ]; then
        pass 7 "8 different ids in ${took} s, all DONE 0 within 25 s"
    else
        fail 7 "different ids=$count, submits took ${took} s, all DONE 0 in 25 s=$all_done"
    fi
fi

# Test 8: nc 127.0.0.1 5000 connects and types nothing; meanwhile submit "echo x" 10
if want 8; then
    sleep 77 | nc "$HOST" "$PORT" >/dev/null 2>&1 &
    NC_PID=$!
    sleep 0.5
    id=$(timeout 2 ./client "$HOST" "$PORT" submit "echo x" 10 2>>"$LOGDIR/client_errors.log" | head -n 1)
    kill "$NC_PID" 2>/dev/null
    pkill -xf "sleep 77" 2>/dev/null
    wait "$NC_PID" 2>/dev/null
    if is_id "$id"; then
        pass 8 "silent connection does not block: got $id within 2 s"
    else
        fail 8 "no id within 2 s while a silent client was connected (got '$id')"
    fi
fi

# Test 9: status T12-99999
if want 9; then
    out=$(C status T12-99999)
    rc=$?
    out=$(echo "$out" | head -n 1)
    if [ "$out" = "T12-99999 UNKNOWN" ] && [ "$rc" -eq 2 ]; then
        pass 9 "unknown id: '$out', exit code 2"
    else
        fail 9 "printed '$out', exit code $rc (want 'T12-99999 UNKNOWN', 2)"
    fi
fi

# Test 10: ps -o pid,ppid,stat,comm --ppid <worker pid>: no process in state Z
if want 10; then
    if alive "$WORKER_PID"; then
        z=$(ps -o stat= --ppid "$WORKER_PID" | grep -c '^Z')
        if [ "$z" -eq 0 ]; then
            pass 10 "no zombie children of the worker"
        else
            fail 10 "$z zombie children of the worker:"
            ps -o pid,ppid,stat,comm --ppid "$WORKER_PID"
        fi
    else
        fail 10 "worker is not running"
    fi
fi

# Test 11: open descriptors of server and worker before and after 100 "echo hi" jobs
if want 11; then
    s0=$(fd_count "$SERVER_PID")
    w0=$(fd_count "$WORKER_PID")
    last=
    for i in $(seq 1 100); do
        last=$(C submit "echo hi" 10 | head -n 1)
        is_id "$last" || break
    done
    finished=no
    if is_id "$last"; then
        for t in $(seq 1 120); do                     # up to 60 s
            if [ "$(C status "$last" | head -n 1)" = "$last DONE 0" ]; then finished=yes; break; fi
            sleep 0.5
        done
    fi
    sleep 1
    s1=$(fd_count "$SERVER_PID")
    w1=$(fd_count "$WORKER_PID")
    if [ "$finished" = yes ] && [ "$s0" -gt 0 ] && [ "$s0" -eq "$s1" ] && [ "$w0" -eq "$w1" ]; then
        pass 11 "descriptors unchanged: server $s0, worker $w0"
    else
        fail 11 "jobs finished=$finished server $s0 -> $s1, worker $w0 -> $w1"
    fi
fi

# Test 12: submit "sleep 30" 60; 1 s later kill -TERM <worker>; 2 s later status and pgrep;
#          then kill -TERM <server> and ./server 5000 again
if want 12; then
    id=$(C submit "sleep 30" 60 | head -n 1)
    sleep 1
    kill -TERM "$WORKER_PID" 2>/dev/null
    sleep 2
    st=$(C status "$id" | head -n 1)
    left=$(pgrep -xf "sleep 30" | wc -l)
    worker_gone=no
    alive "$WORKER_PID" || { worker_gone=yes; wait "$WORKER_PID" 2>/dev/null; }
    zombies=$(ps -eo stat=,comm= | awk '$1 ~ /^Z/ && ($2 == "sh" || $2 == "sleep" || $2 == "worker")' | wc -l)

    kill -TERM "$SERVER_PID" 2>/dev/null
    server_gone=no
    for t in $(seq 1 20); do                          # up to 2 s
        if ! alive "$SERVER_PID"; then server_gone=yes; break; fi
        sleep 0.1
    done
    wait "$SERVER_PID" 2>/dev/null
    ./server "$PORT" >"$LOGDIR/server_restart.log" 2>&1 &
    SERVER_PID=$!
    sleep 0.5
    restarted=no
    if alive "$SERVER_PID" && grep -qx "server: listening on port $PORT" "$LOGDIR/server_restart.log"; then
        restarted=yes
    fi
    if [ "$st" = "$id KILLED SIGNAL 9" ] && [ "$left" -eq 0 ] && [ "$worker_gone" = yes ] \
       && [ "$zombies" -eq 0 ] && [ "$server_gone" = yes ] && [ "$restarted" = yes ]; then
        pass 12 "worker and server stop cleanly, new server starts on the same port"
    else
        fail 12 "status='$st' sleep30 left=$left worker exited=$worker_gone zombies=$zombies server exited in 2 s=$server_gone restarted=$restarted"
    fi
    pkill -9 -xf "sleep 30" 2>/dev/null
fi

# ---------------------------------------------------------------- test 13 (Part 2)

# Delete jobs.log; start server and worker; submit A "echo a" 10; 2 s later submit
# B "sleep 4" 20 and C "echo c" 10; 1 s later kill -9 the server and kill -TERM the
# worker; restart server, then worker; 12 s later status of A, B, C; fetch A and C;
# submit D "echo d" 10.
if want 13; then
    stop_all
    rm -f jobs.log
    rm -rf out
    : >"$LOGDIR/server.log"
    : >"$LOGDIR/worker.log"
    start_server
    start_worker 1
    ja=$(C submit "echo a" 10 | head -n 1)
    sleep 2
    jb=$(C submit "sleep 4" 20 | head -n 1)
    jc=$(C submit "echo c" 10 | head -n 1)
    sleep 1
    kill -9 "$SERVER_PID" 2>/dev/null
    kill -TERM "$WORKER_PID" 2>/dev/null
    sleep 0.5
    wait "$SERVER_PID" 2>/dev/null
    start_server
    start_worker 1
    sleep 12
    sa=$(C status "$ja" | head -n 1)
    sb=$(C status "$jb" | head -n 1)
    sc=$(C status "$jc" | head -n 1)
    fa=$(C fetch "$ja")
    fc=$(C fetch "$jc")
    jd=$(C submit "echo d" 10 | head -n 1)
    if [ "$sa" = "$ja DONE 0" ] && [ "$sb" = "$jb DONE 0" ] && [ "$sc" = "$jc DONE 0" ] \
       && [ "$fa" = "a" ] && [ "$fc" = "c" ] && is_id "$jd" \
       && [ "$jd" != "$ja" ] && [ "$jd" != "$jb" ] && [ "$jd" != "$jc" ]; then
        pass 13 "nothing lost after kill -9: A, B, C DONE 0, new id $jd"
    else
        fail 13 "A='$sa' B='$sb' C='$sc' fetch A='$fa' fetch C='$fc' D='$jd'"
    fi
fi

# ---------------------------------------------------------------- summary

stop_all
echo
echo "== $PASSED passed, $FAILED failed =="
[ "$FAILED" -eq 0 ]
