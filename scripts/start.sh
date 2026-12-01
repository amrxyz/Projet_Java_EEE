#!/usr/bin/env bash
# Lance Kafka (Docker), Eureka, moniteur, superviseur et N philosophes (ports 9001..900N).
# Usage : scripts/start.sh [GATE|SUPERVISE|SANS_VERROU|AVEC_VERROU|JETONS|ZOOKEEPER] [N] [options des philosophes...]
# Interblocage force : scripts/start.sh SUPERVISE 5 --philo.penser-max-ms=0 --philo.pause-entre-fourchettes-ms=3000
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS2_ARG_CONV_EXCL=/opt/   # Git Bash (Windows) : ne pas transformer les chemins /opt/... du conteneur
MODE="${1:-GATE}"; N="${2:-5}"; shift $(( $# < 2 ? $# : 2 ))
mkdir -p logs

if curl -s -o /dev/null http://localhost:8761 || curl -s -o /dev/null http://localhost:8080; then
  echo "Des services tournent deja. Lance d'abord scripts/stop.sh" >&2; exit 1
fi
: > logs/pids
# Maven installe de preference ; sinon le wrapper du projet
[ -f philosopher-service/target/philosopher-service-0.0.1-SNAPSHOT.jar ] ||
  { if command -v mvn > /dev/null; then mvn -q -DskipTests package; else ./mvnw -q -DskipTests package; fi; }

echo "Kafka (docker compose)..."
docker compose up -d kafka > /dev/null
# ZooKeeper dans Docker, sauf si un serveur ecoute deja sur le port 2181
if [ "$MODE" = ZOOKEEPER ] && ! (echo > /dev/tcp/localhost/2181) 2> /dev/null; then
  docker compose up -d zookeeper > /dev/null
fi
# Kafka garde les messages : on vide le topic pour ne pas melanger avec l'execution precedente
for _ in $(seq 1 30); do
  docker exec philo-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list > /dev/null 2>&1 && break
  sleep 1
done
docker exec philo-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --delete --topic philosophes-evenements > /dev/null 2>&1 || true

lancer() { # nom service options...
  local nom="$1" jar="$2/target/$2-0.0.1-SNAPSHOT.jar"; shift 2
  nohup java -jar "$jar" "$@" > "logs/$nom.log" 2>&1 &
  echo $! >> logs/pids; echo "  $nom (pid $!)"
}
attendre() { for _ in $(seq 1 90); do curl -s -o /dev/null "$1" && return 0; sleep 1; done; echo "Pas de reponse de $1" >&2; exit 1; }

echo "Demarrage (mode $MODE, $N philosophes)"
lancer eureka eureka-server
attendre http://localhost:8761
lancer monitor monitor-service
# 3.1 sans verrou : un petit temps de traitement rend la course visible
DELAI=0; [ "$MODE" = SANS_VERROU ] && DELAI=50
lancer supervisor supervisor-service --superviseur.fourchettes="$N" --superviseur.delai-ms=$DELAI
attendre http://localhost:8080/etat
attendre http://localhost:8081/fourchettes
for i in $(seq 1 "$N"); do
  lancer "philosophe-$i" philosopher-service --server.port=$((9000 + i)) --philo.id="$i" --philo.nombre="$N" --philo.mode="$MODE" "$@"
done

echo -e "\nTableau de bord : http://localhost:8080   Eureka : http://localhost:8761   Fourchettes : http://localhost:8081/fourchettes"
echo "Sante d'un service : curl localhost:9001/actuator/health"
echo "Console d'un philosophe : tail -f logs/philosophe-1.log    Arret : scripts/stop.sh"
