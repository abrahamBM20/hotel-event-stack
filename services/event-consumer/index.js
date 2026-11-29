"use strict";

const express = require("express");

function startHealthServer({ serviceName, healthPort, isReady }) {
  const app = express();
  app.get("/health", (_request, response) => {
    const status = isReady() ? 200 : 503;
    response.status(status).json({ service: serviceName, status: isReady() ? "UP" : "STARTING" });
  });

  const server = app.listen(healthPort, "127.0.0.1");
  return new Promise((resolve, reject) => {
    server.once("listening", () => resolve(server));
    server.once("error", reject);
  });
}

module.exports = { startHealthServer };
