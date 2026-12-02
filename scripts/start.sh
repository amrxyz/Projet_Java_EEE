#!/usr/bin/env bash
# Lance Kafka (Docker), Eureka, moniteur, superviseur et N philosophes (ports 9001..900N).
# Usage : scripts/start.sh [GATE|SUPERVISE|SANS_VERROU|AVEC_VERROU|JETONS] [N] [options des philosophes...]
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS2_ARG_CONV_EXCL=/opt/   # Git Bash (Windows) : ne pas transformer les chemins /opt/... du conteneur
MODE="${1:-GATE}"; N="${2:-5}"; shift $(( $# < 2 ? $# : 2 ))
mkdir -p logs

# -m 0.5 : sous Windows un port ferme met 2 s a refuser la connexion ; un service qui tourne repond tout de suite
if curl -s -m 0.5 -o /dev/null http://localhost:8761 || curl -s -m 0.5 -o /dev/null http://localhost:8080; then
  echo "Des services tournent deja. Lance d'abord scripts/stop.sh" >&2; exit 1
fi
: > logs/pids
# Maven installe de preference ; sinon le wrapper du projet
[ -f philosopher-service/target/philosopher-service-0.0.1-SNAPSHOT.jar ] ||
  { if command -v mvn > /dev/null; then mvn -q -DskipTests package; else ./mvnw -q -DskipTests package; fi; }

lancer() { # nom service options...
  local nom="$1" jar="$2/target/$2-0.0.1-SNAPSHOT.jar"; shift 2
  nohup java -jar "$jar" "$@" > "logs/$nom.log" 2>&1 &
  echo $! >> logs/pids; echo "  $nom (pid $!)"
}
attendre() { for _ in $(seq 1 180); do curl -s -m 1 -o /dev/null "$1" && return 0; sleep 0.5; done; echo "Pas de reponse de $1" >&2; exit 1; }

# Tout demarre en parallele : Eureka pendant qu'on prepare Kafka, puis les autres services et les philosophes ensemble
# (les philosophes reessaient tout seuls tant que le superviseur n'est pas enregistre dans Eureka)
echo "Demarrage (mode $MODE, $N philosophes)"
lancer eureka eureka-server

echo "Kafka (docker compose)..."
# Le conteneur philo-kafka existe peut-etre deja, cree depuis un autre dossier du projet (zip telecharge, copie...) :
# "docker compose up" echouerait avec "container name already in use". On reutilise alors celui qui existe.
docker start philo-kafka > /dev/null 2>&1 || docker compose up -d kafka > /dev/null
# Kafka garde les messages : on vide le topic pour ne pas melanger avec l'execution precedente.
# Cette commande sert aussi a attendre que Kafka soit pret (on reessaie tant qu'il ne repond pas).
for _ in $(seq 1 30); do
  sortie=$(docker exec philo-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic philosophes-evenements 2>&1) && break
  case "$sortie" in *"does not exist"*) break ;; esac
  sleep 1
done

lancer monitor monitor-service
lancer supervisor supervisor-service --superviseur.fourchettes="$N"
for i in $(seq 1 "$N"); do
  lancer "philosophe-$i" philosopher-service --server.port=$((9000 + i)) --philo.id="$i" --philo.nombre="$N" --philo.mode="$MODE" "$@"
done
attendre http://localhost:8761
attendre http://localhost:8080/etat
attendre http://localhost:8081/fourchettes

echo -e "\nTableau de bord : http://localhost:8080   Eureka : http://localhost:8761   Fourchettes : http://localhost:8081/fourchettes"
echo "Sante d'un service : curl localhost:9001/actuator/health"
echo "Console d'un philosophe : tail -f logs/philosophe-1.log    Arret : scripts/stop.sh"
