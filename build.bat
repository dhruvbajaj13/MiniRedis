@echo off
rem Usage: build.bat [test|server|bench]
cd /d "%~dp0"
if exist out rmdir /s /q out
dir /s /b src\*.java test\*.java > sources.txt
javac --release 17 -d out @sources.txt || (del sources.txt & exit /b 1)
del sources.txt
if "%1"=="server" (java -cp out miniredis.server.DatabaseServer %2 %3 %4 %5 %6 %7 %8 %9) else if "%1"=="bench" (java -cp out miniredis.benchmark.Benchmark) else (java -cp out miniredis.MiniRedisTest)
