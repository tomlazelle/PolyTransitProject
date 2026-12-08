# Build context: the repository root.   docker build -f samples/coffee-shop/barista-service/Dockerfile .
FROM node:22-slim
WORKDIR /app
COPY typescript/package.json typescript/package-lock.json ./typescript/
RUN cd typescript && npm ci
COPY typescript ./typescript
RUN cd typescript && npm run build
COPY samples/coffee-shop/barista-service ./samples/coffee-shop/barista-service
RUN cd samples/coffee-shop/barista-service && npm install --omit=dev --no-audit --no-fund
WORKDIR /app/samples/coffee-shop/barista-service
CMD ["node", "index.mjs"]
