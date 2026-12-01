"use strict";

const { InvokeCommand, LambdaClient } = require("@aws-sdk/client-lambda");
const { Kafka } = require("kafkajs");
const {
  makeChargeCompletedEvent,
  makePaymentConfirmedEvent,
  parseEvent,
} = require("./event-utils");

const AWS_REGION = process.env.AWS_REGION || "us-east-1";
const KAFKA_TOPIC = process.env.KAFKA_TOPIC || "hotel-events";
const BOOTSTRAP_SERVERS = (process.env.KAFKA_BOOTSTRAP_SERVERS || "localhost:29092")
  .split(",").map((value) => value.trim()).filter(Boolean);
const completionProducer = new Kafka({
  clientId: "payment-charge-completion",
  brokers: BOOTSTRAP_SERVERS,
}).producer();
let producerConnected = false;

function requiredFunctionName(envName) {
  const functionName = process.env[envName];
  if (!functionName) {
    throw new Error(`${envName} is required`);
  }
  return functionName;
}

function makeHandler({ client, functionName, afterInvoke }) {
  return async function handle(event, source) {
    const invokeResult = await client.send(new InvokeCommand({
      FunctionName: functionName,
      InvocationType: "RequestResponse",
      Payload: Buffer.from(JSON.stringify({ event, source })),
    }));

    const payloadText = invokeResult.Payload
      ? Buffer.from(invokeResult.Payload).toString("utf8")
      : "";
    if (invokeResult.FunctionError) {
      throw new Error(`${functionName} returned ${invokeResult.FunctionError}: ${payloadText}`);
    }

    let result = {};
    if (payloadText) {
      try {
        result = JSON.parse(payloadText);
      } catch (error) {
        throw new Error(`${functionName} returned invalid JSON`, { cause: error });
      }
    }
    if (afterInvoke) {
      await afterInvoke(event, result);
    }
    return result;
  };
}

function createConsumer({ serviceName, groupId, healthPort, functionEnv, accepts, afterInvoke }) {
  const kafka = new Kafka({ clientId: serviceName, brokers: BOOTSTRAP_SERVERS });
  const consumer = kafka.consumer({ groupId });
  const lambdaClient = new LambdaClient({ region: AWS_REGION });
  const handler = makeHandler({
    client: lambdaClient,
    functionName: requiredFunctionName(functionEnv),
    afterInvoke,
  });

  let started = false;
  return {
    consumer,
    serviceName,
    healthPort,
    get started() {
      return started;
    },
    async start() {
      await consumer.connect();
      await consumer.subscribe({ topic: KAFKA_TOPIC, fromBeginning: true });
      const run = consumer.run({
        autoCommit: false,
        eachMessage: async ({ topic, partition, message }) => {
          const event = parseEvent(message.value.toString("utf8"));
          const source = {
            topic,
            partition,
            offset: message.offset,
            groupId,
          };

          if (accepts(event.type)) {
            console.log(JSON.stringify({ service: serviceName, eventId: event.eventId, type: event.type }));
            await handler(event, source);
          }
          await consumer.commitOffsets([{
            topic,
            partition,
            offset: (BigInt(message.offset) + 1n).toString(),
          }]);
        },
      });
      started = true;
      await run;
    },
    async stop() {
      await consumer.disconnect();
      lambdaClient.destroy();
    },
  };
}

async function publishChargeCompleted(event, result) {
  if (!producerConnected) {
    await completionProducer.connect();
    producerConnected = true;
  }
  const completion = makeChargeCompletedEvent(event, result);
  await completionProducer.send({
    topic: KAFKA_TOPIC,
    messages: [{
      key: event.body.paymentId,
      value: JSON.stringify(completion),
    }],
  });
}

async function publishPaymentConfirmed(event, result) {
  if (!producerConnected) {
    await completionProducer.connect();
    producerConnected = true;
  }
  const confirmation = makePaymentConfirmedEvent(event, result);
  await completionProducer.send({
    topic: KAFKA_TOPIC,
    messages: [{
      key: event.body.paymentId,
      value: JSON.stringify(confirmation),
    }],
  });
}

function createConsumers() {
  const audit = createConsumer({
    serviceName: "audit-event-consumer",
    groupId: process.env.AUDIT_GROUP_ID || "hotel-audit",
    healthPort: Number(process.env.AUDIT_HEALTH_PORT || 8081),
    functionEnv: "AUDIT_LAMBDA_FUNCTION_NAME",
    accepts: () => true,
  });
  const charge = createConsumer({
    serviceName: "payment-charge-consumer",
    groupId: process.env.PAYMENT_CHARGE_GROUP_ID || "payment-charge",
    healthPort: Number(process.env.PAYMENT_CHARGE_HEALTH_PORT || 8082),
    functionEnv: "PAYMENT_CHARGE_LAMBDA_FUNCTION_NAME",
    accepts: (type) => type === "payment.requested",
    afterInvoke: publishChargeCompleted,
  });
  const confirm = createConsumer({
    serviceName: "payment-confirm-consumer",
    groupId: process.env.PAYMENT_CONFIRM_GROUP_ID || "payment-confirm",
    healthPort: Number(process.env.PAYMENT_CONFIRM_HEALTH_PORT || 8083),
    functionEnv: "PAYMENT_CONFIRM_LAMBDA_FUNCTION_NAME",
    accepts: (type) => type === "payment.charge.completed",
    afterInvoke: publishPaymentConfirmed,
  });
  const metrics = createConsumer({
    serviceName: "hotel-kpi-analytics-consumer",
    groupId: process.env.KPI_GROUP_ID || "hotel-kpi-analytics",
    healthPort: Number(process.env.KPI_HEALTH_PORT || 8085),
    functionEnv: "KPI_METRICS_LAMBDA_FUNCTION_NAME",
    accepts: (type) => [
      "reservation.requested",
      "reservation.status-changed",
      "payment.confirmed",
    ].includes(type),
  });

  return [audit, charge, confirm, metrics];
}

async function disconnectProducer() {
  if (producerConnected) {
    await completionProducer.disconnect();
    producerConnected = false;
  }
}

module.exports = { createConsumer, createConsumers, disconnectProducer, makeHandler };
