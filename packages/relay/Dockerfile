FROM oven/bun:1.4.0-alpine
WORKDIR /app
COPY packages/relay/package.json ./packages/relay/package.json
COPY packages/relay/src ./packages/relay/src
ENV PORT=8787
ENV GAJAEWAY_RELAY_HOST=0.0.0.0
EXPOSE 8787
CMD ["bun", "packages/relay/src/main.ts"]
