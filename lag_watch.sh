#!/bin/sh
# Раз в N секунд пишет в файл лаг обеих групп (колонка LAG у kafka-consumer-groups.sh).
# Использование: ./lag_watch.sh out/lag.log 10 &
OUT=${1:-out/lag.log}; STEP=${2:-10}
while true; do
  echo "=== $(date -u +%Y-%m-%dT%H:%M:%S) UTC" >> "$OUT"
  for G in decision-service iceberg-sink; do
    docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group "$G" 2>&1 | grep -v '^$' >> "$OUT"
  done
  sleep "$STEP"
done
