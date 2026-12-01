@echo off
rem Double-clic (ou "lancer" dans CMD) : demarre et arrete tout le projet depuis une seule fenetre.
chcp 65001 >nul
cd /d "%~dp0"
title Diner des philosophes
java -Dfile.encoding=UTF-8 -Dstdout.encoding=UTF-8 scripts\Lanceur.java %*
pause
