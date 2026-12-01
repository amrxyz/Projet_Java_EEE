# Mesures du Master-Worker (calcul des degres, 10 000 noeuds)

Mediane de 5 executions, en millisecondes. Machine : MINGW64_NT-10.0-26200, 16 coeurs logiques, le 2026-12-01.

| Aretes | 1 Worker | 2 Workers | 3 Workers | 5 Workers | Sequentiel | Resultats identiques |
|---|---|---|---|---|---|---|
| 10000 | 85 | 68 | 60 | 62 | 2 | oui |
| 100000 | 121 | 117 | 113 | 106 | 5 | oui |
| 500000 | 414 | 400 | 398 | 379 | 25 | oui |
| 1000000 | 641 | 520 | 543 | 536 | 65 | oui |
