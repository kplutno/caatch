FROM node:24-alpine AS base

# Install dependencies
FROM base AS deps
WORKDIR /app
COPY package.json package-lock.json* ./
RUN npm ci || npm install

# Build the application
FROM base AS builder
WORKDIR /app
ARG NEXT_PUBLIC_API_URL=http://localhost:8000
ARG NEXT_PUBLIC_IMAGE_TAG=local-dev
ENV NEXT_PUBLIC_API_URL=$NEXT_PUBLIC_API_URL
ENV NEXT_PUBLIC_IMAGE_TAG=$NEXT_PUBLIC_IMAGE_TAG
COPY --from=deps /app/node_modules ./node_modules
COPY . .
RUN npm run build

# Production image (non-root)
FROM base AS runner
WORKDIR /app
ENV NODE_ENV=production

RUN addgroup --system --gid 10001 caatch \
    && adduser --system --uid 10001 --ingroup caatch caatch

COPY --from=builder --chown=caatch:caatch /app/.next/standalone ./
COPY --from=builder --chown=caatch:caatch /app/.next/static ./.next/static

USER caatch

EXPOSE 3000
ENV PORT=3000
ENV HOSTNAME="0.0.0.0"

CMD ["node", "server.js"]
