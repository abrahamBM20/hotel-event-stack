"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const {
  makeChargeCompletedEvent,
  makePaymentConfirmedEvent,
  parseEvent,
} = require("./event-utils");

test("parseEvent validates the shared event envelope", () => {
  const parsed = parseEvent('{"eventId":"e1","type":"payment.requested","body":{"paymentId":"p1"}}');
  assert.equal(parsed.eventId, "e1");
  assert.equal(parsed.type, "payment.requested");
  assert.throws(() => parseEvent('{"type":"payment.requested","body":{}}'), /eventId/);
  assert.throws(() => parseEvent("{"), /valid JSON/);
});

test("charge completion is keyed by payment ID and carries only simulated results", () => {
  const event = makeChargeCompletedEvent({
    body: { paymentId: "p1", reservationId: "r1", amount: 25, currency: "USD" },
  }, { status: "SIMULATED_CHARGED", chargeReference: "SIM-p1" });

  assert.equal(event.eventId, "p1:charge-completed");
  assert.equal(event.type, "payment.charge.completed");
  assert.equal(event.body.status, "SIMULATED_CHARGED");
  assert.equal(event.body.mode, "SIMULATED");
  assert.equal(event.body.chargeReference, "SIM-p1");
  assert.throws(() => makeChargeCompletedEvent({ body: {} }, {}), /paymentId/);
});

test("payment confirmation is emitted only after the database confirms it", () => {
  const event = makePaymentConfirmedEvent({
    body: { paymentId: "p1", reservationId: "r1", amount: 25, currency: "USD" },
  }, { status: "CONFIRMED", mode: "SIMULATED" });

  assert.equal(event.eventId, "p1:confirmed");
  assert.equal(event.type, "payment.confirmed");
  assert.equal(event.body.reservationId, "r1");
  assert.throws(
    () => makePaymentConfirmedEvent({ body: { paymentId: "p1" } }, { status: "FAILED" }),
    /confirmed/,
  );
});
