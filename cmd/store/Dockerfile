# Build from the repository root:  docker build -f cmd/store/Dockerfile -t haystack-store .
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/store ./cmd/store

FROM alpine:3.20
COPY --from=build /out/store /usr/local/bin/store
ENV LISTEN=:9001 DATA_DIR=/hay
VOLUME /hay
EXPOSE 9001
# `store -healthcheck` probes the local /healthz (200 only after recovery)
HEALTHCHECK --interval=3s --timeout=3s --retries=30 CMD ["store", "-healthcheck"]
ENTRYPOINT ["store"]
