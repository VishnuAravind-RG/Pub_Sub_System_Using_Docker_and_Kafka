# Build context is the repo root so the workspace's shared package is available.
FROM node:22-alpine AS deps
WORKDIR /app
# Copy manifests only first: this layer is cached and only re-runs when a
# dependency actually changes, not on every source edit.
COPY package.json package-lock.json* ./
COPY shared/package.json ./shared/
COPY subscriber/package.json ./subscriber/
COPY publisher/package.json ./publisher/
COPY topic-init/package.json ./topic-init/
RUN npm install --omit=dev --workspaces --include-workspace-root

FROM node:22-alpine AS runtime
WORKDIR /app
ENV NODE_ENV=production
RUN apk add --no-cache curl

COPY --from=deps /app/node_modules ./node_modules
COPY package.json ./
COPY shared ./shared
COPY subscriber ./subscriber

# Run as an unprivileged user; the node image ships one ready to use.
USER node

EXPOSE 4000
HEALTHCHECK --interval=15s --timeout=3s --start-period=20s --retries=3 \
  CMD curl -fsS "http://localhost:${PORT:-4000}/healthz" || exit 1

CMD ["node", "subscriber/src/index.js"]
