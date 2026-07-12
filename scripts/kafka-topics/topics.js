// Names must match OrderTopics + exponential backoff delays (2000 → 3000).
// deixando os nomes com padrao diferente order-${sufixo}-create
const TOPICS = [
  { name: "order-create", partitions: 2, replicas: 1 },
  { name: "order-2000-retry-create", partitions: 2, replicas: 1 },
  // { name: "order-3000-retry-create", partitions: 2, replicas: 1 },
  { name: "order-4000-retry-create", partitions: 2, replicas: 1 },
  { name: "order-8000-retry-create", partitions: 2, replicas: 1 },
  { name: "order-16000-retry-create", partitions: 2, replicas: 1 },
  { name: "order-dlq-create", partitions: 1, replicas: 1 },
];

module.exports = { TOPICS };
