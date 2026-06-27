const { Kafka } = require("kafkajs");
const { TOPICS } = require("./topics");

function resolveBootstrapServers() {
  const arg = process.argv[2];
  if (arg?.trim()) {
    return arg.trim();
  }

  const fromEnv = process.env.KAFKA_BOOTSTRAP_SERVERS?.trim();
  if (fromEnv) {
    return fromEnv;
  }

  return "localhost:9092";
}

function parseBrokers(bootstrapServers) {
  return bootstrapServers
    .split(",")
    .map((broker) => broker.trim())
    .filter(Boolean);
}

async function verifyExistingTopics(admin, existingTopics) {
  const topicsToVerify = TOPICS.filter((topic) =>
    existingTopics.has(topic.name)
  ).map((topic) => topic.name);

  if (topicsToVerify.length === 0) {
    return;
  }

  const { topics } = await admin.fetchTopicMetadata({ topics: topicsToVerify });
  const metadataByName = Object.fromEntries(
    topics.map((topic) => [topic.name, topic])
  );

  for (const spec of TOPICS) {
    const metadata = metadataByName[spec.name];
    if (!metadata) {
      continue;
    }

    const partitionCount = metadata.partitions.length;
    if (partitionCount !== spec.partitions) {
      console.warn(
        `Topic '${spec.name}' exists with ${partitionCount} partitions, expected ${spec.partitions}`
      );
    } else {
      console.log(
        `Topic '${spec.name}' already exists with ${partitionCount} partitions`
      );
    }
  }
}

async function createMissingTopics(admin, existingTopics) {
  const topicsToCreate = TOPICS.filter(
    (topic) => !existingTopics.has(topic.name)
  );

  if (topicsToCreate.length === 0) {
    console.log("No new Kafka topics to create.");
    return;
  }

  await admin.createTopics({
    topics: topicsToCreate.map((topic) => ({
      topic: topic.name,
      numPartitions: topic.partitions,
      replicationFactor: topic.replicas,
    })),
    waitForLeaders: true,
  });

  console.log(
    `Created Kafka topics: ${topicsToCreate.map((topic) => topic.name).join(", ")}`
  );
}

async function main() {
  const bootstrapServers = resolveBootstrapServers();
  console.log(`Connecting to Kafka at ${bootstrapServers}`);

  const kafka = new Kafka({
    clientId: "order-async-demo-kafka-topics",
    brokers: parseBrokers(bootstrapServers),
  });

  const admin = kafka.admin();

  await admin.connect();

  try {
    const existingTopics = new Set(await admin.listTopics());
    await verifyExistingTopics(admin, existingTopics);
    await createMissingTopics(admin, existingTopics);
    console.log("Kafka topic setup complete.");
  } finally {
    await admin.disconnect();
  }
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
