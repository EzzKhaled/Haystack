FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY *.go ./
RUN CGO_ENABLED=0 go build -trimpath -o /store .

FROM alpine:3.20
COPY --from=build /store /usr/local/bin/store
ENV STORE_DIR=/data PORT=9000
VOLUME /data
EXPOSE 9000
ENTRYPOINT ["store"]
