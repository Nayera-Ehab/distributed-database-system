@echo off
REM Copy bank_row_by_row.sql to this folder first!
echo Importing bank database...
bin\importer.exe --master http://localhost:9090 --file bank_row_by_row.sql
