#!/usr/bin/env bash
# Partie 5.7 : temps du calcul des degres selon la taille du graphe et le nombre de Workers.
# Prealable : scripts/start.sh GATE 5 --philo.penser-max-ms=600000   (philosophes quasi inactifs)
# Resultat : docs/MESURES.md
cd "$(dirname "$0")/.."
mkdir -p docs
SORTIE=docs/MESURES.md
URL="http://localhost:9001/master/degres?noeuds=10000"
champ() { echo "$1" | grep -oE "\"$2\":[^,}]*" | cut -d: -f2; }

curl -s -m 120 "$URL&aretes=100000" > /dev/null   # echauffement (JVM, groupes Kafka)
{
  echo "# Mesures du Master-Worker (calcul des degres, 10 000 noeuds)"
  echo
  echo "Mediane de 5 executions, en millisecondes. Machine : $(uname -s), $(nproc) coeurs logiques, le $(date +%F)."
  echo
  echo "| Aretes | 1 Worker | 2 Workers | 3 Workers | 5 Workers | Sequentiel | Resultats identiques |"
  echo "|---|---|---|---|---|---|---|"
  for aretes in 10000 100000 500000 1000000; do
    ligne="| $aretes |"; identiques=oui; seq_ms=""
    for w in 1 2 3 5; do
      temps=""
      for _ in 1 2 3 4 5; do
        r=$(curl -s -m 120 "$URL&aretes=$aretes&workers=$w")
        temps="$temps $(champ "$r" tempsDistribueMs)"
        seq_ms="$seq_ms $(champ "$r" tempsSequentielMs)"
        [ "$(champ "$r" resultatIdentiqueAuSequentiel)" = true ] || identiques=NON
      done
      ligne="$ligne $(echo $temps | tr ' ' '\n' | sort -n | sed -n 3p) |"
    done
    echo "$ligne $(echo $seq_ms | tr ' ' '\n' | sort -n | sed -n 10p) | $identiques |"
  done
} > "$SORTIE"
cat "$SORTIE"
