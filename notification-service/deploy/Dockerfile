# Production image: build the real-adapter binary, then run on a slim base.
ARG GO_VERSION=1.25
FROM golang:${GO_VERSION}-alpine AS build
WORKDIR /src
ARG BUILD_TAGS=""
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -tags "${BUILD_TAGS}" -o /out/notification-service ./cmd/notification-service \
 && CGO_ENABLED=0 go build -tags "${BUILD_TAGS}" -o /out/migratectl ./cmd/migratectl

FROM alpine:3.20
RUN adduser -D -u 10001 appuser
COPY --from=build /out/notification-service /app/notification-service
COPY --from=build /out/migratectl /app/migratectl
USER appuser
ENTRYPOINT ["/app/notification-service"]
