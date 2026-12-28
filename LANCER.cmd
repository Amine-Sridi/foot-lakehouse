@echo off
cd /d "%~dp0"
set PYTHONUTF8=1
set PY=python
where py >nul 2>nul && set PY=py -3
%PY% demo.py verifier || goto fin
%PY% demo.py depuis demarrer || goto fin
%PY% rapport\generer.py
:fin
pause
