#!/usr/bin/env bash
# O comando 'set -euo pipefail' faz o seguinte:
# -e: faz com que o script pare imediatamente se qualquer comando retornar um status diferente de zero (erro).
# -u: faz com que o script pare se tentar usar uma variável que não foi definida.
# -o pipefail: faz com que, em comandos encadeados com pipes, se qualquer comando na cadeia falhar, o script retorne erro (em vez de só considerar o último comando).
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TOOL_DIR="${ROOT_DIR}/scripts/kafka-topics"

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}"

echo "Installing Kafka topics tool dependencies..."
npm --prefix "${TOOL_DIR}" install --silent

echo "Creating Kafka topics on ${BOOTSTRAP}..."
KAFKA_BOOTSTRAP_SERVERS="${BOOTSTRAP}" node "${TOOL_DIR}/create-topics.js"

echo "Done."
