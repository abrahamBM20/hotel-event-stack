FROM node:22-alpine
WORKDIR /app

ENV NODE_ENV=production

COPY package.json package-lock.json ./
RUN npm ci --omit=dev && npm cache clean --force

COPY index.js server.js kafka-consumer.js event-utils.js ./
USER node
CMD ["node", "server.js"]
