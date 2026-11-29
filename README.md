# Dîner des philosophes en microservices

Le projet n'utilise que les notions vues dans les 4 TP (dossier `tp/`).

| TP | Notion | Où dans le projet |
|---|---|---|
| TP1 Spring Boot + Docker | port, **plusieurs instances du même service**, Dockerfile, `-p hôte:conteneur` | 5 instances de `philosopher-service` ; un Dockerfile par service ; `docker-compose.yml` |
| TP2 REST + philosophes | `@GetMapping`, `@PostMapping`, `@PathVariable`, `@RequestBody`, `RestClient`, `synchronized`, superviseur puis version distribuée | parties 2, 3.1, 3.2 (superviseur) et 3.3 (philosophes qui se parlent directement) |
| TP Eureka | serveur Eureka, `DiscoveryClient` | les philosophes trouvent le superviseur et les autres philosophes dans Eureka |
| TP Kafka | producteur, `@KafkaListener`, topics, JSON, **groupes de consommateurs**, Docker Compose | événements vers le moniteur ; partie 5 Master–Worker |

## Architecture

```
                        Eureka :8761 (annuaire)
                 ▲ tous s'y enregistrent
 philosopher-service ×5 ──REST──► supervisor-service :8081   (parties 2, 3.1, 3.2)
  (9001..9005)   ◄──REST──► entre philosophes                (partie 3.3, jetons)
                 │
                 │ Kafka "philosophes-evenements"  ──►  monitor-service :8080 (tableau de bord)
                 │ Kafka "graphe-taches" / "graphe-resultats"  (partie 5, Master ↔ Workers)
```

## Lancer

```bash
./mvnw test                                     # 36 tests
scripts/start.sh MODE 5                          # MODE = GATE, SUPERVISE, SANS_VERROU, AVEC_VERROU, JETONS
scripts/demo.sh GATE                             # demonstration commentee pas a pas
scripts/stop.sh ; docker compose down            # tout arreter
```

| Mode | Partie | Ce qu'on observe sur http://localhost:8080 |
|---|---|---|
| `GATE` | 1 | jusqu'à 5 philosophes mangent en même temps |
| `SUPERVISE` | 2 | avec `--philo.penser-max-ms=0 --philo.pause-entre-fourchettes-ms=3000` : **interblocage** (bandeau rouge) |
| `SANS_VERROU` | 3.1 | **conflits** : des fourchettes tenues par deux voisins, jusqu'à 4 philosophes mangent en même temps |
| `AVEC_VERROU` | 3.2 | aucun conflit, au plus 2 à table ; ordre de service : http://localhost:8081/deux/ordre |
| `JETONS` | 3.3 | aucun conflit, aucun interblocage, **sans superviseur** |

**Tout dans Docker** (TP1 + TP Kafka) : `./mvnw -DskipTests package`, puis `MODE=JETONS docker compose up -d --build`.
⚠ Il y a 9 applications Java plus Kafka. La machine virtuelle Docker (Colima) n'a que 2 Go par défaut, ce qui ne suffit pas. Il faut l'agrandir : `colima stop && colima start --cpu 4 --memory 6`.

## Partie 1 — Philosophes gâtés

- Chaque philosophe boucle à l'infini : il réfléchit, a faim, mange, avec des durées aléatoires et sans fourchettes.
- Chaque état est affiché sur sa console et publié dans Kafka (`HUNGRY`, `EATING`, `DONE`).
- **Horloge logique** : un compteur qui augmente de 1 à chaque événement. Le moniteur trie l'historique de chaque philosophe par horloge (http://localhost:8080/historique/1) et repère les numéros manquants.
- Les messages ont pour clé le numéro du philosophe : ceux d'un même philosophe vont dans la même partition et restent dans l'ordre.

## Partie 2 — Superviseur naïf : failles

Le philosophe `i` prend la fourchette `i`, puis la fourchette `i % 5 + 1`, une par une. Il garde la première pendant qu'il attend la seconde.

| # | Faille | Test |
|---|---|---|
| 1 | Interblocage (attente circulaire) | `SuperviseurControllerTest.interblocage`, `PhilosopheTest.partie2_gardeLaGaucheEnAttendantLaDroite` |
| 2 | Condition de course : même fourchette donnée deux fois | `SuperviseurControllerTest.conditionDeCourse`, `SuperviseurHttpTest` |
| 3 | Réponse périmée entre le `GET` et le `POST` | `SuperviseurControllerTest.reponsePerimee` |
| 4 | Rendre la fourchette d'un autre | `SuperviseurControllerTest.rendreLaFourchetteDunAutre` |
| 5 | Aucun contrôle de cohérence | `SuperviseurControllerTest.aucunControle` |
| 6 | Famine possible | expliquée, non testable de façon sûre |

## Partie 3 — Section critique

**3.1 Sans verrou** (`POST /deux/{id}/sans-verrou`) : le philosophe demande ses deux fourchettes en une seule requête. Mais « vérifier les deux, puis réserver les deux » n'est pas atomique, et Tomcat traite chaque requête dans un thread différent. Deux voisins peuvent donc obtenir leur fourchette commune. Test : `SectionCritiqueTest.partie31_...`. En exécution réelle, le moniteur affiche des conflits.

**3.2 Avec verrou** (`POST /deux/{id}/avec-verrou`, la correction du TP2) :
- `synchronized` fait de la méthode une **section critique** : un seul thread à la fois ;
- **les deux fourchettes ou aucune** : on ne tient jamais une seule fourchette, donc pas d'interblocage ;
- **file d'arrivée** : un voisin arrivé avant passe avant, donc pas de famine.

Tests : `partie32_avecVerrou_unSeulDesDeuxVoisins`, `partie32_pasDInterblocage...`, `partie32_pasDeFamine...`.

**3.3 Protocole distribué par jetons** (`Jetons`, `JetonController`, sans superviseur) :
- **Règle d'attribution** : le philosophe `i` mange avec les fourchettes `i` et `i % n + 1`. Au départ, il détient le jeton de la fourchette `i`.
- **Demande** : avoir faim, c'est diffuser à tous une demande `(id, horloge de Lamport)` par REST. Chaque philosophe mémorise toutes les demandes, triées par `(horloge, id)`. C'est un ordre total, identique partout.
- **Transfert** : un jeton est donné à la **demande la plus ancienne** qui en a besoin, sauf si son détenteur est en train de manger avec.
- **Exclusion mutuelle** : un jeton est unique, et on ne mange qu'en détenant les deux.
- **Pas d'interblocage** : la demande la plus ancienne obtient toujours ses deux jetons.
- **Pas de famine, équité** : une demande finit toujours par devenir la plus ancienne. Le service suit l'ordre des demandes.
- **Délais et retransmission** : un message non reçu est renvoyé toutes les 500 ms. Chaque passage d'un jeton porte un numéro, ce qui fait ignorer un jeton reçu deux fois.
- **Découverte** : l'adresse de chaque philosophe est trouvée dans Eureka, grâce à la métadonnée `philo-id`.
- **Limite** : si un philosophe tombe définitivement en panne, les jetons qu'il détient sont perdus. Il faudrait un détecteur de pannes, ce qui n'est pas traité.

Tests (`JetonsTest`) : 5 philosophes affamés en même temps, 20 repas chacun, avec des jetons qui voyagent avec des délais aléatoires. Aucune fourchette n'est jamais utilisée par deux philosophes, et tout le monde mange ses 20 repas. Un jeton retransmis n'est pas dédoublé.

## Partie 5 — Master–Worker sur un graphe (Kafka)

- **Master** : le philosophe qui reçoit la requête. **Workers** : les 5 philosophes, tous dans le même groupe `workers` (TP Kafka 1.8). Le topic `graphe-taches` a 5 partitions, une par Worker.
- **Partitionnement par arêtes** : l'arête `i` va dans la tâche `i % k`. Chaque Worker reçoit sa liste d'arêtes et renvoie le degré partiel des nœuds. Le Master additionne les résultats.
- **Pas de double comptage** : chaque arête appartient à exactement une tâche, même quand ses deux nœuds sont dans des « zones » différentes. Vérifié : somme des degrés = 2 × nombre d'arêtes, et résultat identique au calcul séquentiel.
- **Panne ou retard d'un Worker** : sans résultat au bout de 3 s, le Master relance la tâche. Un résultat en double, arrivé en retard, est ignoré (`putIfAbsent`). De plus, si un Worker s'arrête, Kafka donne sa partition aux autres membres du groupe.
- **Taille des messages** : Kafka refuse les messages de plus de 1 Mo, donc une tâche contient au plus 40 000 arêtes.
- **Accessibilité** (s → t, graphe orienté) : parcours en largeur par étapes. À chaque étape, chaque Worker renvoie les successeurs de la frontière dans ses arêtes.

```bash
curl "localhost:9001/master/degres?noeuds=10000&aretes=100000&taches=5"
curl "localhost:9001/master/accessible?noeuds=2000&aretes=4000&s=1&t=777"
```

Mesures (Mac M-series, 10 000 nœuds) :

| Arêtes | 5 Workers | 2 Workers | Séquentiel |
|---|---|---|---|
| 10 000 | 91 ms | 49 ms | 5 ms |
| 100 000 | 143 ms | 95 ms | 9 ms |
| 1 000 000 | 308 ms (25 tâches) | 256 ms | 45 ms |

**Limites du parallélisme** : calculer un degré ne coûte presque rien. Le temps est dominé par la communication : conversion en JSON, passage par Kafka, attente du résultat le plus lent. Le distribué n'est donc pas plus rapide ici, et plus de Workers veut dire plus de messages. Il devient utile quand le calcul par tâche est coûteux, ou quand le graphe ne tient pas dans la mémoire d'une seule machine.

## Tests (36, JUnit 5 + Mockito)

| Classe | Contenu |
|---|---|
| `SuperviseurControllerTest`, `SuperviseurHttpTest` | failles de la partie 2 |
| `SectionCritiqueTest` | 3.1 (course) et 3.2 (pas de course, pas d'interblocage, pas de famine) |
| `PhilosopheTest` | cycle et horloge, parties 2 et 3.2, **résilience** : superviseur arrêté puis relancé |
| `JetonsTest` | 3.3 : exclusion mutuelle, pas d'interblocage ni de famine, **retransmission** |
| `MasterWorkerTest` | distribué = séquentiel, pas de double comptage, **Worker en panne** : tâche relancée et doublon ignoré |
| `MoniteurTest` | historique par horloge, états, événements manquants, fourchettes |

Résilience observée en vrai :
- Un Worker arrêté pendant le calcul ne change pas le résultat.
- Les événements publiés pendant un arrêt du moniteur ne sont pas perdus (TP Kafka 1.6).

**Ce que les tests ne prouvent pas** : ils montrent des exécutions particulières. L'absence d'interblocage et de famine **dans toutes les exécutions possibles** demanderait une vérification formelle.
