"use strict";

const { startHealthServer } = require("./index");
const { createConsumers, disconnectProducer } = require("./kafka-consumer");

async function main() {
  const consumers = createConsumers();
  const servers = [];
  for (const consumer of consumers) {
    servers.push(await startHealthServer({
      serviceName: consumer.serviceName,
      healthPort: consumer.healthPort,
      isReady: () => consumer.started,
    }));
  }

  for (const consumer of consumers) {
    consumer.start()
      .then(() => { consumer.started = true; })
      .catch((error) => {
        console.error(`Kafka consumer ${consumer.serviceName} stopped:`, error);
        process.exit(1);
      });
  }

  const shutdown = async () => {
    await Promise.all(consumers.map((consumer) => consumer.stop()));
    await disconnectProducer();
    await Promise.all(servers.map((server) => new Promise((resolve) => server.close(resolve))));
  };
  process.once("SIGTERM", () => { void shutdown(); });
  process.once("SIGINT", () => { void shutdown(); });
}

main().catch((error) => {
  console.error("Could not start event consumers:", error);
  process.exitCode = 1;
});
