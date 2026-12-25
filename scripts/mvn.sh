#!/usr/bin/env bash
# Runs Maven inside a Java 21 Docker container. Usage: scripts/mvn.sh clean package -DskipTests
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$HOME/.m2"
exec docker run --rm --user "$(id -u):$(id -g)" \
  -e MAVEN_CONFIG=/var/maven/.m2 \
  -v "$ROOT":/workspace -v "$HOME/.m2":/var/maven/.m2 -w /workspace \
  maven:3.9-eclipse-temurin-21 mvn -Duser.home=/var/maven -B "$@"
