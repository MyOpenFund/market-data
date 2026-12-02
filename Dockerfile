FROM python:3.12-slim-trixie

# pg_dump must be at least the catalogue's major version (16).
RUN apt-get update \
    && apt-get install -y --no-install-recommends postgresql-client tzdata ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

# supercronic: pinned release, SHA-256 checked.
ARG TARGETARCH
ARG SUPERCRONIC_VERSION=v0.2.52
ARG SUPERCRONIC_SHA256_AMD64=e618162b8c48b42027460defcfebf68349011c99c65e263a9965623a035be48f
ARG SUPERCRONIC_SHA256_ARM64=24b5a952bd025cb4d49f900b9c68e3d7c525e155296b08457cb9bc6514be2a1d
RUN set -eu; \
    case "${TARGETARCH:-amd64}" in \
      amd64) sha="${SUPERCRONIC_SHA256_AMD64}" ;; \
      arm64) sha="${SUPERCRONIC_SHA256_ARM64}" ;; \
      *) echo "unsupported architecture: ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    curl -fsSL -o /usr/local/bin/supercronic \
      "https://github.com/aptible/supercronic/releases/download/${SUPERCRONIC_VERSION}/supercronic-linux-${TARGETARCH:-amd64}"; \
    echo "${sha}  /usr/local/bin/supercronic" | sha256sum -c -; \
    chmod 0755 /usr/local/bin/supercronic

WORKDIR /src
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN pip install --no-cache-dir . && rm -rf /src

COPY docker/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod 0755 /usr/local/bin/entrypoint.sh

# Cron schedule: set DAILY_CRON from the provider probes. Until then, a placeholder.
ENV TZ=Europe/Paris \
    DAILY_CRON="30 6 * * 2-6" \
    PYTHONUNBUFFERED=1

USER 3001:3002
WORKDIR /tmp
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
