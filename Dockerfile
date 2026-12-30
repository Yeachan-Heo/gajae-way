# Multi-stage build for gajae-way

# Build stage: compile all binaries
FROM oven/bun:1.4.0 AS builder

WORKDIR /build

# Copy source
COPY package.json bun.lock tsconfig.json biome.json bunfig.toml ./
COPY packages ./packages
COPY scripts ./scripts

# Install dependencies and build
RUN bun install --frozen-lockfile
RUN bun run build

# Runtime stage: minimal image with compiled binaries and gjc
FROM oven/bun:1.4.0

# Install system dependencies: curl (for gjc), procps (for healthcheck), Python (for optional commons lookups)
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    procps \
    python3 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy compiled binaries from builder
COPY --from=builder /build/dist /usr/local/bin

# Install gjc (required by gateway for AI runtime), pinned to the release
# declared by the gateway manifest so the installer and binary always match
COPY packages/gateway/package.json /tmp/gjc-install/package.json
RUN cd /tmp/gjc-install && \
    GJC_VERSION="$(python3 -c 'import json; print(json.load(open("package.json"))["gjc"]["version"])')" && \
    curl -fsSL "https://raw.githubusercontent.com/Yeachan-Heo/gajae-code/v${GJC_VERSION}/scripts/install.sh" -o install.sh && \
    bash install.sh --ref "v${GJC_VERSION}" && \
    cp /root/.local/bin/gjc /usr/local/bin/gjc && \
    chmod +x /usr/local/bin/gjc && \
    rm -rf /tmp/gjc-install /root/.local/bin

# Create non-root user for security (use existing user if available, else create with UID 1001)
RUN id gajaeway 2>/dev/null || useradd -m -u 1001 gajaeway

# Set up home directory with proper permissions
RUN mkdir -p /home/gajaeway/.gajaeway && \
    mkdir -p /home/gajaeway/.gjc && \
    chown -R gajaeway:gajaeway /home/gajaeway 2>/dev/null || true

USER gajaeway

# Environment setup
ENV GAJAEWAY_HOME=/home/gajaeway/.gajaeway
ENV HOME=/home/gajaeway
ENV GJC_EXECUTABLE=/usr/local/bin/gjc

# gjc agent directory (isolated to container, not shared with host by default)
# Can be overridden by mounting host's ~/.gjc at runtime for credentials/models
ENV GJC_CODING_AGENT_DIR=/home/gajaeway/.gjc

# Expose volumes
VOLUME ${GAJAEWAY_HOME}
VOLUME /home/gajaeway/.gjc

# Health check: verify the gateway is accepting connections and ready
HEALTHCHECK --interval=30s --timeout=10s --start-period=10s --retries=3 \
    CMD gajaeway status --ready > /dev/null 2>&1 || exit 1

# Run the gateway in daemon mode
CMD ["gajaeway-gateway", "daemon"]
