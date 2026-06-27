const TOPICS = [
  { name: "orders.created", partitions: 2, replicas: 1 },
  { name: "orders.created-retry", partitions: 2, replicas: 1 },
  { name: "orders.created.dlq", partitions: 1, replicas: 1 },
];

module.exports = { TOPICS };
