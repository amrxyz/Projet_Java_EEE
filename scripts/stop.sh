#!/usr/bin/env bash
# Arrete tous les services du projet (Eureka, moniteur, superviseur, philosophes), quel que soit
# le moyen de lancement : start.sh, lancer.cmd ou une commande tapee a la main.
cd "$(dirname "$0")/.."

# 1. arret propre des processus que start.sh a notes
if [ -f logs/pids ]; then
  pids=$(cat logs/pids)
  for pid in $pids; do kill "$pid" 2>/dev/null || true; done
  for pid in $pids; do
    for _ in $(seq 1 30); do kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
  done
  rm -f logs/pids
fi

# 2. filet de securite : tout processus Java qui execute un jar du projet (ou le lanceur) est arrete
NOMS='eureka-server-0.0.1|monitor-service-0.0.1|supervisor-service-0.0.1|philosopher-service-0.0.1|Lanceur'
if command -v powershell.exe > /dev/null 2>&1; then        # Windows (Git Bash)
  powershell.exe -NoProfile -Command "\$n = 0; Get-CimInstance Win32_Process -Filter \"Name='java.exe'\" | Where-Object { \$_.CommandLine -match '$NOMS' } | ForEach-Object { Stop-Process -Id \$_.ProcessId -Force -ErrorAction SilentlyContinue; \$n++ }; if (\$n) { Write-Output \"\$n processus restants arretes\" }" | tr -d '\r'
else                                                          # Linux, macOS
  pkill -f -- "$NOMS" 2> /dev/null; sleep 1
  pkill -9 -f -- "$NOMS" 2> /dev/null || true
fi

echo "Services arretes"
docker ps --format '{{.Names}}' 2>/dev/null | grep -q '^philo-kafka$' && echo "Kafka tourne toujours : 'docker compose down' pour l'arreter"
exit 0
