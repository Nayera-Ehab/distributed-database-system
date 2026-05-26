@echo off
REM build.bat — builds all binaries on Windows
echo [1/3] Building master...
go build -o bin\master.exe .\cmd\master
if errorlevel 1 (echo ERROR building master & exit /b 1)
echo [2/3] Building slave...
go build -o bin\slave.exe .\cmd\slave
if errorlevel 1 (echo ERROR building slave & exit /b 1)
echo [3/3] Building importer...
go build -o bin\importer.exe .\cmd\importer
if errorlevel 1 (echo ERROR building importer & exit /b 1)
echo.
echo All binaries built successfully!
echo   bin\master.exe
echo   bin\slave.exe
echo   bin\importer.exe
