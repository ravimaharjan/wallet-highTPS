#!/usr/bin/env bash
# run_steps.sh - one k6 run per rate, with the sampler labeled per step
RATES=${RATES:-"2500"}
DURATION=${DURATION:-180s}
mkdir -p results
echo "rate,start_epoch,end_epoch" > results/steps.csv

wait_drain() {   # until commands + credits lag < 100, at most 3 minutes
  sleep 10
  for i in $(seq 1 36); do
    lag=$(tail -1 results/samples.csv | awk -F, '{print $3+$4}')
    [ "${lag:-999999}" -lt 100 ] && return
    sleep 5
  done
}

for r in $RATES; do
  echo "rate_$r" > /tmp/step_label
  s=$(date +%s)
  k6 run -e RATE=$r -e DURATION=$DURATION \
      --summary-export=results/k6_$r.json loadtest/transferv2.js
  e=$(date +%s)
  echo "$r,$s,$e" >> results/steps.csv
  echo "drain" > /tmp/step_label
  wait_drain
done
echo "done" > /tmp/step_label



