#!/usr/bin/env bash
# Arrete les services lances par start.sh et attend qu'ils soient vraiment arretes
cd "$(dirname "$0")/.."
if [ -f logs/pids ]; then
  pids=$(cat logs/pids)
  for pid in $pids; do kill "$pid" 2>/dev/null || true; done
  for pid in $pids; do
    for _ in $(seq 1 30); do kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
    kill -9 "$pid" 2>/dev/null || true
  done
  rm -f logs/pids
fi
echo "Services arretes"
docker ps --format '{{.Names}}' 2>/dev/null | grep -q '^philo-kafka$' && echo "Kafka tourne toujours : 'docker compose down' pour l'arreter"
exit 0
