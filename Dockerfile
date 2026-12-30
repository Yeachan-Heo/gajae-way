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

# Install gjc (required by gateway for AI runtime) at the release pinned by the
# gateway manifest. The assets come straight from that release: the tag is already
# known, so the build needs no installer and no rate-limited GitHub API request.
COPY packages/gateway/package.json /tmp/gjc-install/package.json
RUN cd /tmp/gjc-install && \
    GJC_VERSION="$(python3 -c 'import json; print(json.load(open("package.json"))["gjc"]["version"])')" && \
    case "$(uname -m)" in \
        x86_64) ASSET=gjc-linux-x64 ;; \
        aarch64) ASSET=gjc-linux-arm64 ;; \
        *) echo "No gjc release binary for $(uname -m)" >&2; exit 1 ;; \
    esac && \
    RELEASE="https://github.com/Yeachan-Heo/gajae-code/releases/download/v${GJC_VERSION}" && \
    curl -fsSL --retry 3 -O "${RELEASE}/${ASSET}" -O "${RELEASE}/gajae-release-binaries.sha256" && \
    grep " ${ASSET}\$" gajae-release-binaries.sha256 | sha256sum -c - && \
    install -m 755 "${ASSET}" /usr/local/bin/gjc && \
    HOME=/tmp/gjc-install gjc --version | grep -Fx "gjc/${GJC_VERSION}" && \
    rm -rf /tmp/gjc-install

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
