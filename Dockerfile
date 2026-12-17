FROM python:3.12-slim-trixie

# pg_dump 16 from PGDG (signed key): dumps restore with the store stack's postgres:16 tools.
RUN apt-get update \
    && apt-get install -y --no-install-recommends tzdata ca-certificates curl gnupg \
    && install -d /usr/share/keyrings \
    && curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc \
       | gpg --dearmor -o /usr/share/keyrings/pgdg.gpg \
    && . /etc/os-release \
    && echo "deb [signed-by=/usr/share/keyrings/pgdg.gpg] https://apt.postgresql.org/pub/repos/apt ${VERSION_CODENAME}-pgdg main" \
       > /etc/apt/sources.list.d/pgdg.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends postgresql-client-16 \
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
ARG OPEN_DATA_STORE_VERSION=0.4.1
RUN echo "myopenfund-open-data-store==${OPEN_DATA_STORE_VERSION}" > /tmp/constraints.txt \
    && pip install --no-cache-dir -c /tmp/constraints.txt . \
    && rm -rf /src /tmp/constraints.txt

COPY docker/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod 0755 /usr/local/bin/entrypoint.sh

# Cron schedule: 04:30 Paris, Tuesday to Saturday, after each US session is published (by
# about 20:20 ET since the 23/5 extended hours, probe 2026-12-11). HOME: the root file system
# is read-only.
ENV TZ=Europe/Paris \
    DAILY_CRON="30 4 * * 2-6" \
    HOME=/tmp \
    PYTHONUNBUFFERED=1

USER 3001:3002
WORKDIR /tmp
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
