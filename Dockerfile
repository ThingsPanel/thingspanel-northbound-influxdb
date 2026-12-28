FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod main.go ./
RUN CGO_ENABLED=0 go build -buildvcs=false -trimpath -ldflags='-s -w' -o /out/app .
FROM alpine:3.21
RUN apk add --no-cache ca-certificates && adduser -D -H -u 10001 app
COPY --from=build /out/app /app
COPY LICENSE /usr/share/doc/influxdb-connector/LICENSE
USER 10001
EXPOSE 18086
ENTRYPOINT ["/app"]
