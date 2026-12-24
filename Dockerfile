# ── Build stage ──
FROM node:24-bookworm AS ui-builder

WORKDIR /ui
COPY ui/package.json ui/pnpm-lock.yaml ui/pnpm-workspace.yaml ./
RUN corepack enable && corepack prepare pnpm@11.8.0 --activate && pnpm install --frozen-lockfile
COPY ui .
RUN pnpm build

FROM rust:latest AS builder

WORKDIR /app

# Copy manifests first for dependency caching
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY benches ./benches
COPY tests ./tests

# Copy pre-built UI assets
COPY --from=ui-builder /ui/dist ./ui/dist

# Build release binary
RUN cargo build --release --locked --features full && \
    strip target/release/liven

# ── Runtime stage ──
FROM debian:bookworm-slim

# Install runtime dependencies
RUN apt-get update -qq && \
    apt-get install -y -qq --no-install-recommends \
    ca-certificates \
    openssl \
    && rm -rf /var/lib/apt/lists/*

# Create LIVEN user and directories
RUN groupadd -r liven && \
    useradd -r -g liven -d /var/lib/liven -s /sbin/nologin liven && \
    mkdir -p /var/lib/liven /var/lib/liven-anchor /var/log/liven /etc/liven && \
    chown -R liven:liven /var/lib/liven /var/lib/liven-anchor /var/log/liven && \
    chmod 700 /var/lib/liven /var/lib/liven-anchor /var/log/liven

# Copy binary and config
COPY --from=builder /app/target/release/liven /usr/local/bin/liven
COPY docker/liven.toml /etc/liven/liven.toml

# Expose ports (db_port, webui_port). The dashboard is disabled on 0.0.0.0
# unless docker/liven.toml is overridden with allow_insecure_webui = true behind
# a trusted HTTPS reverse proxy.
EXPOSE 43121 43120

# Data and the external integrity anchor are separate volumes: the anchor must
# outlive the container and live outside the data directory.
VOLUME ["/var/lib/liven", "/var/lib/liven-anchor"]

# Default config path and persistent working directory
ENV LIVEN_CONFIG=/etc/liven/liven.toml
WORKDIR /var/lib/liven

# Switch to non-root user
USER liven

# Default command
ENTRYPOINT ["/usr/local/bin/liven"]
CMD ["start", "--config", "/etc/liven/liven.toml"]

# Health check
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
  CMD /usr/local/bin/liven status || exit 1
