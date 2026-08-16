# Order Async Demo

Este projeto é um exemplo prático de mensageria assíncrona utilizando **Spring Boot 3.x** e **Apache Kafka**. O objetivo é simular um cenário de alta disponibilidade e resiliência no processamento de pedidos (orders), contando com partições, réplicas de consumidores e estratégias de retry/DLQ (Dead Letter Queue).

#### Exemplo do balanceamento ocorrendo entre 2 instancias no docker
![Imagem do balanceamento de carga ocorrendo](assets/balanceamento.png)
---

## 🏗️ Arquitetura do Exemplo

*   **Topologia do Kafka:** O tópico de pedidos é configurado com **2 partições**.
*   **Balanceamento de Carga:** Subimos duas instâncias do microserviço (`order-service-1` e `order-service-2`) no mesmo `groupId`. O Kafka balanceia as partições automaticamente entre as réplicas de consumidores.
*   **Gateway de pagamento (WireMock):** O consumer chama `POST /payments` num mock. Valor **> 100** devolve **500** e dispara retry + DLQ; o restante é aprovado (200).
*   **Resiliência (Retries & DLQ):** Configurado com tentativas de reprocessamento em caso de falhas e direcionamento automático para um tópico de **DLQ** se o erro persistir, evitando a perda de mensagens.
*   **Isolamento de Ambiente:** Uso de Multi-stage Dockerfiles e redes isoladas para garantir que a comunicação interna aconteça sem conflitos com o ambiente local.

---

## 🛠️ Tecnologias Utilizadas

*   Java 21
*   Spring Boot 3.3.x
*   Spring para Apache Kafka
*   Apache Kafka & Zookeeper (Confluent Platform 7.5.0)
*   Kafka UI (Interface visual para gerenciamento do cluster na porta `8085`)
*   WireMock (gateway de pagamento mock na porta `8089`)
*   Docker & Docker Compose

---

## 🚀 Como Rodar o Projeto

Você não precisa ter o Java ou o Maven instalados na sua máquina física, o Docker se encarrega de compilar e rodar tudo em containers através do conceito de *Multi-stage build*.

### 1. Subir a Infraestrutura (Kafka, Zookeeper e WireMock)
Se você preferir subir primeiro o ecossistema do Kafka (e o mock de pagamento) para garantir que esteja de pé antes das aplicações, execute:
```bash
docker compose up zookeeper kafka kafka-ui wiremock -d
```

O WireMock fica em `http://localhost:8089`. Sem ele o consumer não consegue processar o pagamento.

### 2. Criar os tópicos (somente ambiente local)
Em produção, os tópicos são provisionados pela infra (Terraform, Helm, etc.). Localmente, use o script Node em `scripts/kafka-topics/` — ele **não faz parte** da aplicação Java:

```bash
./scripts/create-kafka-topics.sh
```

Requisito: Node.js instalado localmente.

Ou diretamente:

```bash
cd scripts/kafka-topics && npm install
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 npm run create
```

O utilitário verifica tópicos existentes, cria os que faltam e encerra. A aplicação Spring Boot **não** cria tópicos ao subir.

### 3. Subir as aplicações
- Para subir as aplicações no Docker (já inclui a criação dos tópicos via serviço `kafka-init` e o WireMock via `depends_on`):
```bash
docker compose up wiremock order-service-1 order-service-2
```

- Para desenvolvimento local fora do Docker, crie os tópicos e suba o WireMock antes de rodar a app:
```bash
docker compose up zookeeper kafka kafka-ui wiremock -d
./scripts/create-kafka-topics.sh
./mvnw spring-boot:run -Dspring-boot.run.arguments="--server.port=8083"
```

Dica: Para derrubar todo o ambiente limpando volumes antigos e tabelas de roteamento de DNS do Docker, utilize:
```
docker compose down --volumes --remove-orphans
```

## 📊 Monitoramento e Logs (Acompanhamento em Tempo Real)
Para validar o balanceamento de carga do Kafka entregando mensagens para as diferentes réplicas, você pode inspecionar os logs diretamente pelo terminal.

- Ver os logs de ambas as instâncias do Spring juntas:
```Bash
docker compose logs -f order-service-1 order-service-2
```

- Ver os logs isolados apenas da Instância 2:
```Bash
docker compose logs -f order-service-2
```

- Acompanhar apenas as últimas 50 linhas de log para evitar poluição visual:
```Bash
docker compose logs -f --tail 50 order-service-1
```

## 🖥️ Interface Visual (Kafka UI)
Com o ambiente rodando, acesse no seu navegador:
👉 http://localhost:8085

Por lá você consegue ver as 2 partições ativas, o consumo das mensagens por cada clientId e monitorar se alguma mensagem caiu no tópico de retry ou DLQ.

## 💡 Desenvolvimento Local (Fora do Docker)
Se quiser rodar uma instância extra do projeto direto pela sua IDE ou terminal local para testes rápidos, o projeto está configurado com Spring Profiles.

1. Suba o Kafka e o WireMock: `docker compose up zookeeper kafka kafka-ui wiremock -d`
2. Crie os tópicos: `./scripts/create-kafka-topics.sh`
3. Rode a aplicação na porta desejada:

```Bash
./mvnw spring-boot:run -Dspring-boot.run.arguments="--server.port=8083"
```
(O projeto usa `localhost:9092` para o Kafka e `http://localhost:8089` para o pagamento, definidos no `application.yml`.)

Para forçar o caminho de retry/DLQ, envie um pedido com `amount` maior que 100 (o `scripts/batch-gen.sh` já inclui o pedido `121` nesse cenário).

## 🧪 Testes

Por padrão, `./mvnw test` **não** sobe Docker: a tag `integration` fica de fora. Os testes de integração usam Testcontainers (Kafka) e precisam do Docker.

- Testes unitários:
```bash
./mvnw test
```

- Testes de integração:
```bash
./mvnw test -Pintegration
```

- Todos os testes (unitários + integração):
```bash
./mvnw test -Pall
```

`./mvnw test` também gera o relatório JaCoCo em `target/site/jacoco/index.html` e **falha** se o coverage de instruções do projeto ficar abaixo de 70% (`jacoco.minimum` no `pom.xml`).

### Hook pre-push
Antes de cada `git push`, o hook em `.githooks/pre-push` roda `./mvnw test` (unitários + check de coverage). Se algum teste falhar ou o coverage estiver abaixo de 70%, o push é cancelado.

Num clone novo, ative os hooks uma vez:

```bash
git config core.hooksPath .githooks
```

Para pular o hook numa emergência:

```bash
git push --no-verify
```

Para ver os containers do Testcontainers sendo criados e destruídos enquanto o teste roda, use outro terminal:

```bash
watch -n 0.5 'docker ps -a --filter label=org.testcontainers=true --format "table {{.ID}}\t{{.Status}}\t{{.Names}}\t{{.Image}}"'
```

---

### O que esse README resolve para você:
1. **Explica o projeto:** Deixa claro para quem olhar (ou para você no futuro) que o projeto tem 2 partições, 2 instâncias, mock de pagamento (WireMock) e trata erros com Retry/DLQ.
2. **Evita dores de cabeça com Docker:** Já deixa documentado o comando `--build` e a limpeza de volumes (`--volumes`), impedindo que o cache do Docker trave o desenvolvimento de novo.
3. **Facilita o teste:** Coloca os comandos de logs mastigados para você só copiar e colar enquanto testa o fluxo de mensagens.

