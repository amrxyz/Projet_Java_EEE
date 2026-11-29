#!/usr/bin/env bash
# Demonstration pas a pas : affiche chaque commande puis l'execute.
# Usage : scripts/demo.sh [GATE|SUPERVISE]
cd "$(dirname "$0")/.."
MODE="${1:-GATE}"
etape() { echo; echo -e "\033[1;34m==> $1\033[0m"; echo -e "\033[1;32m\$ $2\033[0m"; sleep 1; eval "$2"; }

etape "1. Arreter ce qui tourne deja" "scripts/stop.sh"
etape "2. Demarrer Kafka dans Docker (TP Kafka)" "docker compose up -d kafka"
etape "3. Verifier les conteneurs" "docker ps --format 'table {{.Names}}\t{{.Image}}\t{{.Ports}}'"
etape "4. Compiler les 4 micro-services" "./mvnw -q -DskipTests package 2>/dev/null && ls */target/*.jar"
if [ "$MODE" = SUPERVISE ]; then
  etape "5. Lancer Eureka, moniteur, superviseur et 5 philosophes (partie 2, interblocage force)" \
        "scripts/start.sh SUPERVISE 5 --philo.penser-max-ms=0 --philo.pause-entre-fourchettes-ms=3000"
else
  etape "5. Lancer Eureka, moniteur, superviseur et 5 philosophes (partie 1)" "scripts/start.sh GATE 5"
fi
etape "6. Services enregistres dans Eureka (TP Eureka)" \
      "sleep 15; curl -s localhost:8761/eureka/apps | grep -o '<instanceId>[^<]*' | cut -d'>' -f2"
etape "7. Console du philosophe 1" "sleep 5; grep '^Philosophe' logs/philosophe-1.log | tail -5"
etape "8. Etat des fourchettes chez le superviseur (REST)" "curl -s localhost:8081/fourchettes; echo"
etape "9. Historique du philosophe 1 reconstruit par le moniteur (horloge logique)" \
      "curl -s localhost:8080/historique/1 | head -c 400; echo"
echo; echo -e "\033[1;34m==> Tableau de bord : http://localhost:8080\033[0m"
