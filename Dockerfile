# Built and run once with Docker 29.5 on linux/arm64 (Colima), 30 December 2026.
# The base images are pinned by digest; the digests were looked up on 2026-12-30.

FROM node:26.6-alpine@sha256:a4fb14143ee24c038c851864fe85fd90f9121abc8fdca3092798bcc02e06b1d8 AS web
WORKDIR /src/web
COPY web/package.json web/package-lock.json ./
RUN npm ci
COPY web/ ./
RUN npm run build

FROM golang:1.27.5-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS build
WORKDIR /src
COPY go.mod ./
COPY cmd/ cmd/
COPY client/ client/
COPY internal/ internal/
COPY --from=web /src/internal/webui/dist/ internal/webui/dist/
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/pulsemq ./cmd/pulsemq
RUN mkdir /out/data

# No shell and no package manager, running as uid 65532.
FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=build /out/pulsemq /usr/local/bin/pulsemq
# A new named volume takes its owner from this directory.
COPY --from=build --chown=65532:65532 /out/data /data
USER 65532:65532
ENV PULSEMQ_LISTEN=0.0.0.0:7150 PULSEMQ_HTTP=0.0.0.0:7160 PULSEMQ_DATA_DIR=/data PULSEMQ_LOG_FORMAT=json
VOLUME /data
EXPOSE 7150 7160
HEALTHCHECK --interval=10s --timeout=4s --start-period=20s --retries=3 CMD ["/usr/local/bin/pulsemq", "healthcheck"]
ENTRYPOINT ["/usr/local/bin/pulsemq"]
CMD ["broker"]
