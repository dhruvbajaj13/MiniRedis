#!/bin/sh
# Usage: ./build.sh [test|server|bench] [server options]
set -e
cd "$(dirname "$0")"
rm -rf out
javac --release 17 -d out $(find src test -name '*.java')
case "${1:-test}" in
  test)   java -cp out miniredis.MiniRedisTest ;;
  server) shift; exec java -cp out miniredis.server.DatabaseServer "$@" ;;
  bench)  java -cp out miniredis.benchmark.Benchmark ;;
  *)      echo "Usage: ./build.sh [test|server|bench]"; exit 1 ;;
esac
