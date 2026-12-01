"use strict";

function parseEvent(value) {
  let event;
  try {
    event = JSON.parse(value);
  } catch (error) {
    throw new Error("Kafka message is not valid JSON", { cause: error });
  }

  if (!event || typeof event !== "object" || typeof event.eventId !== "string"
      || typeof event.type !== "string" || !event.body || typeof event.body !== "object"
      || Array.isArray(event.body)) {
    throw new Error("Kafka message must contain eventId, type, and object body");
  }
  return event;
}

function makeChargeCompletedEvent(sourceEvent, result) {
  const paymentId = sourceEvent.body.paymentId;
  if (!paymentId) {
    throw new Error("payment.requested body is missing paymentId");
  }

  return {
    eventId: `${paymentId}:charge-completed`,
    type: "payment.charge.completed",
    occurredAt: new Date().toISOString(),
    body: {
      paymentId,
      reservationId: sourceEvent.body.reservationId,
      amount: sourceEvent.body.amount,
      currency: sourceEvent.body.currency,
      status: result.status,
      chargeReference: result.chargeReference,
      mode: "SIMULATED",
    },
  };
}

function makePaymentConfirmedEvent(sourceEvent, result) {
  const paymentId = sourceEvent.body.paymentId;
  if (!paymentId || result.status !== "CONFIRMED") {
    throw new Error("Payment confirmation result is missing a confirmed paymentId");
  }

  return {
    eventId: `${paymentId}:confirmed`,
    type: "payment.confirmed",
    occurredAt: new Date().toISOString(),
    body: {
      paymentId,
      reservationId: result.reservationId || sourceEvent.body.reservationId,
      amount: result.amount ?? sourceEvent.body.amount,
      currency: result.currency || sourceEvent.body.currency,
      status: result.status,
      mode: result.mode || "SIMULATED",
    },
  };
}

module.exports = { makeChargeCompletedEvent, makePaymentConfirmedEvent, parseEvent };
