# Build hb for the target platform before building this image. The build context
# needs only hb, package manifests, tsconfig.json and src/; it must contain no secrets.
FROM node:24.14.1-bookworm-slim AS javascript
WORKDIR /build
COPY package.json package-lock.json tsconfig.json ./
RUN npm ci --ignore-scripts --no-audit --no-fund
COPY src ./src
RUN npm run build && npm prune --omit=dev --ignore-scripts --no-audit --no-fund

FROM node:24.14.1-bookworm-slim
WORKDIR /app
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates git openssh-client ripgrep python3 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=javascript /build/node_modules ./node_modules
COPY --from=javascript /build/dist ./dist
COPY --from=javascript --chmod=0644 /build/package.json ./package.json
COPY --chmod=0755 hb /usr/local/bin/hb
COPY --chmod=0755 hb-lark /usr/local/bin/hb-lark
COPY --chmod=0755 hb-migrate /usr/local/bin/hb-migrate
COPY feishu-cli /app/feishu-cli
RUN chmod -R a+rX /app/feishu-cli \
    && test -s /etc/ssl/certs/ca-certificates.crt
USER node
ENTRYPOINT ["/usr/local/bin/hb"]
