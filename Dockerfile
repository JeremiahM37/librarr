# Base images are pinned by digest for reproducible, tamper-evident builds;
# Dependabot (docker ecosystem) opens PRs to move them forward.
FROM golang:1.26-alpine@sha256:4d2cf55d41880773be5cf6ad35fbdd53d3555d44e476a7892594482eac973bbe AS builder

WORKDIR /build

# Cache dependencies.
COPY go.mod go.sum ./
RUN go mod download

# Build the binary.
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /librarr ./cmd/librarr/

# --- Runtime image ---
FROM alpine:3.21@sha256:bc21487101ae47172509130ee1092cc273a831968d64b617776d1f69c81e42ab

LABEL org.opencontainers.image.title="Librarr" \
      org.opencontainers.image.source="https://github.com/jcraney143/librarr" \
      org.opencontainers.image.licenses="MIT"

# Pull in Alpine security fixes published since the pinned base digest.
RUN apk upgrade --no-cache && \
    apk add --no-cache ca-certificates tzdata su-exec && \
    adduser -D -u 1000 librarr

COPY --from=builder /librarr /usr/local/bin/librarr
COPY entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod +x /usr/local/bin/entrypoint.sh

# No USER directive here on purpose - entrypoint.sh starts as root so it can
# fix up ownership on whatever gets mounted at /data and /books/*, then
# drops to PUID:PGID (default 1000:1000, matching the adduser above) via
# su-exec before ever executing the librarr binary itself.
EXPOSE 5050

# /readyz answers 200 only when the database is reachable. busybox wget is
# already in the base image, so no extra package is needed.
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
  CMD wget -q -O /dev/null "http://127.0.0.1:${LIBRARR_PORT:-5050}/readyz" || exit 1

ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
