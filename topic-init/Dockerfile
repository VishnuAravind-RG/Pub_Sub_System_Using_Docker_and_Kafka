FROM node:22-alpine AS deps
WORKDIR /app
COPY package.json package-lock.json* ./
COPY shared/package.json ./shared/
COPY subscriber/package.json ./subscriber/
COPY publisher/package.json ./publisher/
COPY topic-init/package.json ./topic-init/
RUN npm install --omit=dev --workspaces --include-workspace-root

FROM node:22-alpine AS runtime
WORKDIR /app
ENV NODE_ENV=production

COPY --from=deps /app/node_modules ./node_modules
COPY package.json ./
COPY shared ./shared
COPY topic-init ./topic-init

USER node

CMD ["node", "topic-init/src/index.js"]
