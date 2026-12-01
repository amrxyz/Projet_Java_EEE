# Dîner des philosophes en microservices

Rapport technique : [docs/RAPPORT.md](docs/RAPPORT.md). Mesures : [docs/MESURES.md](docs/MESURES.md).

## Prérequis

Java 17 ou plus, Maven (ou `./mvnw`), Docker Desktop démarré. Sous Windows, lancer les scripts dans **Git Bash**.

## Lancer sous Windows (le plus simple)

Double-cliquer sur `lancer.cmd`, ou taper `lancer` dans CMD depuis le dossier du projet, puis choisir un numéro.
Le programme ouvre Docker Desktop au besoin, démarre Kafka et les services, puis ouvre le tableau de bord.
Taper `0` pour tout arrêter. Il faut garder la fenêtre ouverte pendant la démonstration.

## Lancer avec les scripts (Git Bash, Mac, Linux)

```bash
mvn verify                       # compiler et lancer les 48 tests
scripts/start.sh MODE 5          # voir le tableau ci-dessous
scripts/stop.sh                  # arreter les services (puis : docker compose down)
```

Tableau de bord : http://localhost:8080. Arrêter un mode avant d'en lancer un autre.

| Mode | Partie | Ce qu'on observe |
|---|---|---|
| `GATE` | 1 | jusqu'à 5 philosophes mangent en même temps |
| `SUPERVISE` | 2 | superviseur naïf : un **interblocage** peut survenir (au hasard des durées) |
| `SANS_VERROU` | 3.1 | des **conflits** sur des fourchettes peuvent survenir (au hasard) |
| `AVEC_VERROU` | 3.2 | aucun conflit, au plus 2 à table ; ordre : http://localhost:8081/deux/ordre |
| `JETONS` | 3.3 | aucun conflit, sans superviseur, fourchettes quelconques |

## Master-Worker (partie 5)

Pendant qu'un mode tourne :

```bash
curl "localhost:9001/master/degres?noeuds=10000&aretes=100000&taches=5&workers=5"
curl "localhost:9001/master/accessible?noeuds=2000&aretes=4000&s=1&t=777"
```

Refaire les mesures :

```bash
scripts/start.sh GATE 5 --philo.penser-max-ms=600000
scripts/mesures.sh
```

## Docker

```bash
mvn -DskipTests package
MODE=JETONS docker compose up -d --build
docker compose logs -f philosophe1
```

Il y a 8 applications Java (Eureka, moniteur, superviseur, 5 philosophes) et Kafka : prévoir au moins 6 Go de mémoire pour Docker.

## Intégration continue et supervision

`.github/workflows/ci.yml` lance les tests, construit les images et déploie le système avec Docker Compose à chaque push. Santé d'un service : `curl localhost:9001/actuator/health`.
