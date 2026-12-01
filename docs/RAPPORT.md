# Le dîner des philosophes en microservices : rapport technique

## 1. Architecture

```
                        Eureka :8761 (annuaire)
                 ▲ tous s'y enregistrent
 philosopher-service ×5 ──REST──► supervisor-service :8081   (parties 2, 3.1, 3.2)
  (9001..9005)   ◄──REST──► entre philosophes                (partie 3.3, jetons)
                 │ Kafka "philosophes-evenements"  ──►  monitor-service :8080 (tableau de bord)
                 │ Kafka "graphe-taches" / "graphe-resultats"  (partie 5, Master et Workers)
```

| Service | Rôle |
|---|---|
| `eureka-server` | annuaire : aucune adresse écrite en dur |
| `philosopher-service` | un philosophe (5 instances) ; aussi Master et Worker |
| `supervisor-service` | fourchettes centralisées, sans puis avec verrou |
| `monitor-service` | consomme les événements, reconstruit l'historique, affiche le tableau de bord |

Technologies : Java 17, Spring Boot, REST, Eureka, Kafka, Docker, GitHub Actions. Resilience4j n'est pas utilisé.

Le mode se choisit avec `philo.mode` : `GATE`, `SUPERVISE`, `SANS_VERROU`, `AVEC_VERROU`, `JETONS`.

## 2. Philosophes gâtés (partie 1)

Chaque philosophe réfléchit, a faim et mange pendant des durées aléatoires, sans ressource partagée. Il publie `HUNGRY`, `EATING` et `DONE` dans Kafka avec une **horloge logique locale** (+1 par événement). Le moniteur trie l'historique de chaque philosophe par horloge et signale les numéros manquants. La clé du message est le numéro du philosophe.

## 3. Superviseur naïf (partie 2)

Le philosophe i prend la fourchette i puis la fourchette (i mod 5) + 1, une par une : il demande si elle est libre (`GET`), puis la prend (`POST`).

| Faille | Test |
|---|---|
| Interblocage (attente circulaire) | `SuperviseurControllerTest.interblocage` |
| Condition de course : fourchette donnée deux fois | `conditionDeCourse`, `SuperviseurHttpTest` |
| Réponse périmée entre le `GET` et le `POST` | `reponsePerimee` |
| Rendre la fourchette d'un autre | `rendreLaFourchetteDunAutre` |
| Aucun contrôle de cohérence | `aucunControle` |
| Famine possible | argumentée, non testable de façon sûre |

## 4. Section critique (parties 3.1 et 3.2)

**Sans verrou**, « vérifier les deux fourchettes puis les réserver » n'est pas atomique : deux threads Tomcat peuvent donner la fourchette commune à deux voisins.

**Avec verrou**, la méthode est `synchronized` (le contrôleur Spring est unique, donc le verrou aussi). On réserve les deux fourchettes ou aucune (pas d'attente en tenant une ressource, donc pas d'interblocage). Une file d'arrivée empêche un voisin arrivé plus tard de passer devant (pas de famine).

## 5. Protocole distribué par jetons (partie 3.3)

Il n'y a ni superviseur ni service de fourchettes. Au départ, le philosophe i détient le jeton de la fourchette i.

**Règle d'attribution.** À chaque demande, le philosophe reçoit deux fourchettes différentes tirées au hasard parmi les 5, voisines ou non (`ProtocoleDistribue.attribuer`).

**Messages (HTTP).**

| Message | Contenu | Rôle |
|---|---|---|
| demande | id, horloge de Lamport, deux fourchettes | diffusée à tous |
| fin | la demande terminée | diffusée à tous |
| jeton | numéro de fourchette, numéro de passage | envoyé à un seul philosophe |

**Règle de transfert.** Chacun mémorise les demandes, triées par (horloge, id) : un ordre total identique partout. Un jeton part vers la demande la plus ancienne qui en a besoin, sauf si son détenteur mange avec.

**Propriétés (argument, pas preuve formelle).**
- *Exclusion mutuelle* : chaque jeton est unique et il faut les deux pour manger.
- *Pas d'interblocage* : la demande la plus ancienne finit par recevoir ses deux jetons.
- *Pas de famine, équité* : toute demande finit par devenir la plus ancienne.

**Délais et retransmission.** Les envois passent par une file par destinataire : ils ne bloquent pas et restent dans l'ordre. Un envoi sans réponse (connexion 1 s, lecture 2 s) est répété toutes les 500 ms. Les doublons sont sans effet : numéro de passage pour un jeton, horloge de la dernière demande finie pour une demande.

## 6. Tests (partie 4)

48 tests JUnit 5, lancés par `mvn verify`.

| Type | Classes | Ce qui est vérifié |
|---|---|---|
| Unitaires (Mockito) | `JetonsTest`, `PhilosopheTest`, `MoniteurTest`, `MasterWorkerTest`, `SuperviseurControllerTest` | demandes horodatées, gestion et attribution des jetons, libération, erreurs |
| Intégration | `IntegrationTest`, `SuperviseurHttpTest` | 5 services Spring Boot réels : diffusion et transfert par HTTP |
| Concurrence | `IntegrationTest`, `SectionCritiqueTest` | demandes simultanées, jamais deux utilisateurs d'une fourchette, tous terminent |
| Résilience | `IntegrationTest`, `PhilosopheTest`, `MasterWorkerTest` | délais, messages et accusés perdus (15 %), philosophe injoignable puis de retour, superviseur arrêté, Worker muet |

**Observé en exécution réelle** (Windows, 5 philosophes) : `JETONS` 280 s sans blocage ni conflit, au plus 2 philosophes à table  ; arrêt brutal d'un Worker pendant un calcul : résultat correct après 45,5 s.

**Ce que les tests établissent et ce qu'ils n'établissent pas.** Ils montrent que, sur les exécutions jouées, aucune fourchette n'a eu deux utilisateurs et que chacun a terminé ses repas. Ils ne prouvent pas l'exclusion mutuelle, l'absence d'interblocage ou l'équité pour **toutes** les exécutions : il faudrait une vérification formelle (par exemple un modèle TLA+ ou Promela du protocole).

## 7. Master-Worker (partie 5)

- **Architecture** : le philosophe qui reçoit la requête est le Master. Les 5 philosophes sont Workers (le Master compris), dans le même groupe Kafka. Le topic des tâches a 5 partitions.
- **Partitionnement par arêtes** : l'arête i va dans la tâche i mod k. Chaque tâche transporte au plus 20 000 arêtes pour rester sous la limite de 1 Mo de Kafka.
- **Pas de double comptage** : chaque arête appartient à une seule tâche, donc la somme des degrés vaut 2 × le nombre d'arêtes.
- **Panne ou retard** : après 3 s sans résultat, la tâche est renvoyée. Un résultat en double est ignoré. Quand un Worker meurt, Kafka attend environ 45 s avant de redonner sa partition : le Master abandonne seulement après 30 relances (erreur 503).
- **Accessibilité** : parcours en largeur par étapes. Chaque Worker reçoit ses arêtes et la partie utile de la frontière, puis renvoie les successeurs.

### Performances

Voir [MESURES.md](MESURES.md), produit par `scripts/mesures.sh`. Le calcul distribué est plus lent que le calcul séquentiel pour toutes les tailles mesurées, et passer de 1 à 5 Workers gagne peu. Le calcul d'un degré coûte très peu : le temps est dominé par la conversion en JSON, le passage par Kafka et l'attente du résultat le plus lent. Les 5 Workers partagent aussi la même machine. Le parallélisme devient utile si le calcul par tâche est coûteux ou si le graphe ne tient pas sur une seule machine.

L'accessibilité renvoie toutes les arêtes à chaque étape : la communication croît avec le nombre d'étapes.

## 8. DevOps (partie 6)

| Besoin | Réalisation |
|---|---|
| Conteneurisation | un `Dockerfile` par service, `docker-compose.yml` |
| Communication asynchrone | Kafka (événements et tâches) |
| Orchestration | Docker Compose ; Kubernetes n'est pas réalisé |
| CI/CD | `.github/workflows/ci.yml` : tests, images, déploiement avec Docker Compose, vérification du moniteur |
| Supervision | `GET /actuator/health` sur chaque service, tableau de bord |
| Journalisation | sortie de chaque service (`logs/`, `docker compose logs`) |
| Pannes | `restart: on-failure`, retransmissions et relances |

## 9. Difficultés rencontrées et solutions

| Difficulté | Cause | Solution |
|---|---|---|
| Mode jetons figé après une minute environ | envois HTTP bloquants : un jeton faisait des allers-retours imbriqués avec un voisin pas encore prévenu de la fin d'un repas, jusqu'à bloquer tous les appels | envois non bloquants, une file ordonnée par destinataire |
| Faux conflits sur le tableau de bord | le « je prends » d'un philosophe arrivait avant le « je rends » du précédent | publier la fin du repas et attendre Kafka avant de libérer |
| Service jamais « prêt » (`/actuator/health`) | la boucle infinie bloquait le démarrage Spring | boucle dans son propre thread |
| Panne d'un Worker | Kafka met environ 45 s à réattribuer sa partition | nombre de relances porté à 30 |

## 10. Limites

- **Jetons** : si un philosophe tombe, ses jetons sont perdus. S'il redémarre seul (Docker), il recrée son jeton initial, qui peut alors exister en double, et sa première demande peut être ignorée : dans ce mode, il faut relancer les 5 philosophes ensemble. Il faudrait un détecteur de pannes et une régénération des jetons.
- **Superviseur et moniteur** : état en mémoire, une seule instance. Un philosophe en attente et en panne bloque ses voisins en mode avec verrou. En partie 3, la libération ne vérifie pas le détenteur.
- **Infrastructure** : un seul courtier Kafka.
- **Non réalisé** : la comparaison avec un outil de coordination distribuée (partie 3.4) et l'orchestration avec Kubernetes (partie 6).
- **Reste à vérifier** : le déploiement Docker Compose de la chaîne GitHub Actions n'a pas encore été exécuté.
