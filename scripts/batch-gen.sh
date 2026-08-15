#!/bin/bash

# URL do endpoint da sua API Java (ajuste a porta e o path se necessário)
URL="http://localhost:8081/orders"

# Array simulando os dados em formato JSON compactado para o Bash
orders=(
  '{"orderId": "101", "customerId": "Arthur Dent", "amount": 22.00}'
  '{"orderId": "102", "customerId": "Ford Prefect", "amount": 30.50}'
  '{"orderId": "103", "customerId": "Tricia McMillan", "amount": 29.90}'
  '{"orderId": "104", "customerId": "Zaphod Beeblebrox", "amount": 30.00}'
  '{"orderId": "105", "customerId": "Marvin", "amount": 0.99}'
  '{"orderId": "106", "customerId": "Arthur Dent", "amount": 22.00}'
  '{"orderId": "107", "customerId": "Ford Prefect", "amount": 30.50}'
  '{"orderId": "108", "customerId": "Tricia McMillan", "amount": 29.90}'
  '{"orderId": "109", "customerId": "Zaphod Beeblebrox", "amount": 30.00}'
  '{"orderId": "110", "customerId": "Marvin", "amount": 0.99}'
  '{"orderId": "111", "customerId": "Arthur Dent", "amount": 22.00}'
  '{"orderId": "112", "customerId": "Ford Prefect", "amount": 30.50}'
  '{"orderId": "113", "customerId": "Tricia McMillan", "amount": 29.90}'
  '{"orderId": "114", "customerId": "Zaphod Beeblebrox", "amount": 30.00}'
  '{"orderId": "115", "customerId": "Marvin", "amount": 0.99}'
  '{"orderId": "116", "customerId": "Arthur Dent", "amount": 22.00}'
  '{"orderId": "117", "customerId": "Ford Prefect", "amount": 30.50}'
  '{"orderId": "118", "customerId": "Tricia McMillan", "amount": 29.90}'
  '{"orderId": "119", "customerId": "Zaphod Beeblebrox", "amount": 30.00}'
  '{"orderId": "120", "customerId": "Marvin", "amount": 0.99}'
  '{"orderId": "121", "customerId": "Failing Gateway", "amount": 150.00}'
)

echo "🚀 Iniciando o envio de pedidos via cURL..."
echo "----------------------------------------"

# Loop para percorrer cada item do array
for order in "${orders[@]}"; do
  echo "📦 Enviando: $order"

  # Executa o cURL enviando o JSON no corpo (POST)
  curl -X POST "$URL" \
       -H "Content-Type: application/json" \
       -d "$order" \
       -w "\n👉 Status Code: %{http_code}\n\n" \
       --silent

  # Opcional: um pequeno delay de 0.5 segundos entre as requisições para não estourar tudo de uma vez
  sleep 0.1
done

echo "----------------------------------------"
echo "✅ Envio finalizado!"