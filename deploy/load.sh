#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
out=${OUT:-../docs/bench/m2}
mkdir -p "$out"

report() { go run ../cmd/loadreport "$@"; }

up() {
  for _ in $(seq 1 90); do
    curl -sf "http://$1" >/dev/null && return
    sleep 1
  done
  echo "timeout waiting for $1" >&2
  exit 1
}

metric() { curl -s "http://$1/metrics" | awk -v n="$2" '$1 == n { print $2 }'; }

fresh() {
  docker compose --profile ha down -v >/dev/null 2>&1 || true
  docker compose up -d nats osrm ingest >/dev/null 2>&1
  up localhost:9101/healthz
}

sim() {
  VEHICLES=$1 FAULTS=${2:-0} docker compose up -d sim >/dev/null 2>&1
  up localhost:9102/metrics
}

stats() { docker stats --no-stream --format '{{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}'; }

stream() {
  curl -s "http://localhost:8222/jsz?consumers=true" | python -c '
import json, sys
d = json.load(sys.stdin)
for a in d["account_details"]:
    for s in a["stream_detail"]:
        if s["name"] != "POSITIONS":
            continue
        print("stream_last_seq", s["state"]["last_seq"])
        print("stream_msgs", s["state"]["messages"])
        for c in s.get("consumer_detail", []):
            print("consumer", c["name"], "pending", c["num_pending"], "ack_pending", c["num_ack_pending"],
                  "redelivered", c["num_redelivered"], "ack_floor", c["ack_floor"]["stream_seq"])'
}

recover() {
  local t0=$SECONDS want=$1
  for _ in $(seq 1 120); do
    local n lag
    n=$(metric localhost:9101 ingest_index_vehicles || true)
    lag=$(metric localhost:9101 nats_consumer_lag || true)
    if [[ "${n:-0}" == "$want" && "${lag:-1}" == "0" ]]; then
      echo "recovered_after_s $((SECONDS - t0)) vehicles $n lag $lag"
      return
    fi
    sleep 1
  done
  echo "not recovered after 120 s: vehicles ${n:-?} lag ${lag:-?}"
}

steady() {
  local n=$1 window=$2 faults=${3:-0} file=$4
  fresh
  sim "$n" "$faults"
  {
    echo "vehicles $n faults $faults"
    report -warmup 30s -window "$window"
    stats
  } >"$out/$file"
  echo "wrote $out/$file"
}

resilience() {
  local file=$out/resilience.txt
  fresh
  sim 20000
  sleep 30
  {
    echo "== ingest graceful restart"
    docker compose restart ingest >/dev/null 2>&1
    up localhost:9101/healthz
    recover 20000

    echo "== ingest killed"
    stream | grep consumer
    docker compose kill ingest >/dev/null 2>&1
    stream | grep consumer
    sleep 5
    docker compose start ingest >/dev/null 2>&1
    up localhost:9101/healthz
    recover 20000
    sleep 40
    echo "retried_after_kill $(metric localhost:9101 ingest_messages_retried_total)"
    curl -s http://localhost:9101/metrics | grep '^ingest_messages_rejected_total'

    echo "== nats restart"
    docker compose restart nats >/dev/null 2>&1
    up localhost:8222/healthz
    recover 20000
    sleep 10
    echo "sim_publish_errors $(metric localhost:9102 sim_publish_errors_total)"
    echo "sim_skipped $(metric localhost:9102 sim_messages_skipped_total)"

    echo "== accounting after stopping the simulator"
    docker compose stop sim >/dev/null 2>&1
    sleep 40
    docker compose logs sim 2>&1 | grep "sim totals" | tail -1
    stream

    echo "== simulator restart"
    sim 20000
    sleep 10
    recover 20000
    curl -s "http://localhost:9101/nearest?lat=41.035&lng=29.0&k=1000&radius=50000" | python -c '
import json, sys
from collections import Counter
d = json.load(sys.stdin)
print("index_vehicles", d["vehicles"], "sampled", len(d["matches"]), "epochs", dict(Counter(m["Epoch"] for m in d["matches"])))'
    docker compose logs sim 2>&1 | grep "sim running" | tail -2
  } 2>&1 | tee "$file"
}

m3=${OUT3:-../docs/bench/m3}

gateway() {
  WS_QUEUE=${1:-4096} WS_FLUSH=${2:-0s} docker compose up -d --force-recreate gateway >/dev/null 2>&1
  up localhost:9103/healthz
}

sampler() {
  while :; do
    docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}'
  done
}

usage() {
  python -c '
import sys, collections
cpu, mem = collections.defaultdict(list), collections.defaultdict(float)
unit = {"KiB": 1/1024, "MiB": 1, "GiB": 1024, "B": 1/1048576}
for line in open(sys.argv[1]):
    p = line.split()
    if len(p) < 3 or not p[1].endswith("%"):
        continue
    cpu[p[0]].append(float(p[1][:-1]) / 100)
    m = p[2]
    for u in sorted(unit, key=len, reverse=True):
        if m.endswith(u):
            mem[p[0]] = max(mem[p[0]], float(m[:-len(u)]) * unit[u])
            break
for n in sorted(cpu):
    v = cpu[n]
    print(f"docker {n} cpu_cores_mean={sum(v)/len(v):.2f} cpu_cores_max={max(v):.2f} mem_mb_max={mem[n]:.0f} samples={len(v)}")
' "$1"
}

wsrun() {
  local file=$1
  shift
  local tmp
  tmp=$(mktemp)
  sampler >"$tmp" &
  local pid=$!
  docker compose run --rm wsload "$@" >"$m3/$file" 2>"$m3/${file%.txt}.log"
  kill "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  usage "$tmp" >>"$m3/$file"
  rm -f "$tmp"
  echo "wrote $m3/$file"
}

wsfresh() {
  fresh
  gateway "${1:-4096}" "${2:-0s}"
  sim 20000
  sleep 30
}

restart() {
  local how=$1 file=$2 ha=${3:-}
  wsfresh
  if [[ $ha ]]; then
    docker compose --profile ha up -d gateway2 lb >/dev/null 2>&1
    up localhost:9104/healthz
    sleep 5
  fi
  (
    sleep 60
    local t0 t1
    t0=$(date +%s.%N)
    if [[ $how == kill ]]; then
      docker compose kill gateway >/dev/null 2>&1
      until docker compose start gateway >/dev/null 2>&1 && [[ $(docker compose ps -q --status running gateway) ]]; do sleep 0.2; done
    else
      docker compose restart gateway >/dev/null 2>&1
    fi
    until curl -sf localhost:9103/healthz >/dev/null; do sleep 0.1; done
    t1=$(date +%s.%N)
    echo "gateway_$how unavailable_s $(python -c "print(f'{$t1 - $t0:.1f}')")" >>"$m3/${file%.txt}.down"
  ) &
  wsrun "$file" -clients 10000 -rate 1000 -mix street:1 -warmup 20s -window 90s -metrics "" ${ha:+-url ws://lb:8080/ws}
  wait
  cat "$m3/${file%.txt}.down" >>"$m3/$file"
  rm -f "$m3/${file%.txt}.down"
}

ws() {
  mkdir -p "$m3"
  case $1 in
    ws-1k)
      wsfresh
      wsrun ws-1k.txt -clients 1000 -rate 500 -window 120s
      wsrun ws-1k-overlap.txt -clients 1000 -rate 500 -window 120s -overlap
      ;;
    ws-10k)
      wsfresh
      wsrun ws-10k-street.txt -clients 10000 -rate 1000 -mix street:1 -window 120s
      wsrun ws-10k-street-overlap.txt -clients 10000 -rate 1000 -mix street:1 -window 120s -overlap
      wsrun ws-10k-mixed.txt -clients 10000 -rate 1000 -mix "${MIX10K:-street:0.95,district:0.05}" -window 120s
      wsrun ws-10k-default.txt -clients 10000 -rate 1000 -window 60s
      ;;
    ws-10k-flush)
      wsfresh 4096 100ms
      wsrun ws-10k-street-flush100.txt -clients 10000 -rate 1000 -mix street:1 -window 120s
      wsrun ws-10k-mixed-flush100.txt -clients 10000 -rate 1000 -mix "${MIX10K:-street:0.95,district:0.05}" -window 120s
      wsrun ws-10k-default-flush100.txt -clients 10000 -rate 1000 -window 60s
      ;;
    ws-slow)
      for q in 256 4096 16384; do
        wsfresh "$q"
        wsrun "ws-slow-queue-$q.txt" -clients 1000 -rate 500 -slow 0.2 -slow-wait 250ms -window 60s
      done
      ;;
    ws-restart)
      [[ ${ONLY:-} == kill ]] || restart graceful ws-restart-graceful.txt
      restart kill ws-restart-kill.txt
      ;;
    ws-ha)
      restart graceful ws-ha-graceful.txt ha
      restart kill ws-ha-kill.txt ha
      ;;
  esac
}

case "${1:-all}" in
  ws-1k | ws-10k | ws-10k-flush | ws-slow | ws-restart | ws-ha) ws "$1" ;;
  ws-all)
    for s in ws-1k ws-10k ws-10k-flush ws-slow ws-restart ws-ha; do ws "$s"; done
    ;;
  steady)
    steady 1000 120s 0 steady-1000.txt
    steady 5000 120s 0 steady-5000.txt
    steady 20000 120s 0 steady-20000.txt
    ;;
  sustained) steady 20000 600s 0 sustained-20000.txt ;;
  faults) steady 20000 120s 0.01 faults-20000.txt ;;
  resilience) resilience ;;
  all)
    "$0" steady
    "$0" sustained
    "$0" faults
    "$0" resilience
    ;;
esac
