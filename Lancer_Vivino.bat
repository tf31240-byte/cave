@echo off
chcp 65001 >nul
cd /d "%~dp0"
python --version >nul 2>&1
if errorlevel 1 (
  echo Python n'est pas installe. Installez-le depuis https://www.python.org/downloads/
  echo en cochant "Add python.exe to PATH", puis relancez ce fichier.
  pause
  exit /b 1
)
echo Installation des composants (la premiere fois seulement)...
python -m pip install -q -r requirements.txt
python vivino_local.py %*
echo.
echo Termine. Importez maintenant vivino_resultats.json dans l'app.
pause
