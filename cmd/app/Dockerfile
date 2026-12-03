# Build from the repository root:   docker build -f cmd/app/Dockerfile -t haystack-app .
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/app ./cmd/app

FROM alpine:3.20
COPY --from=build /out/app /usr/local/bin/app
ENV LISTEN=:8000
EXPOSE 8000
# `app -healthcheck` probes the local /healthz (no curl/wget needed)
HEALTHCHECK --interval=3s --timeout=3s --retries=20 CMD ["app", "-healthcheck"]
ENTRYPOINT ["app"]
