FROM oven/bun:1.4.0-alpine
WORKDIR /app
COPY packages/relay/package.json ./packages/relay/package.json
COPY packages/relay/src ./packages/relay/src
ENV PORT=8787
ENV GAJAEWAY_RELAY_HOST=0.0.0.0
# Hashed workspace bindings live here. Mount a persistent volume at /data or
# bindings are lost whenever the container is replaced.
ENV GAJAEWAY_RELAY_DATA_DIR=/data
RUN mkdir -p /data && chmod 700 /data
VOLUME ["/data"]
EXPOSE 8787
CMD ["bun", "packages/relay/src/main.ts"]
