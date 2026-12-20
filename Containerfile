FROM quay.io/hummingbird/go:1.27-builder AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN install -d -m 0750 -o 65532 -g 65532 /out/data \
 && go tool templ generate -path internal/features \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ritastar ./cmd/www

FROM quay.io/hummingbird/static:latest
WORKDIR /app

COPY --from=build --chown=0:0 --chmod=0755 /out/ritastar /usr/local/bin/ritastar
COPY --from=build --chown=65532:65532 /out/data /app/data

ENV RITA_ENV=prod \
    RITA_HOST=0.0.0.0 \
    RITA_PORT=8080 \
    RITA_DATA_DIR=/app/data

VOLUME ["/app/data"]
EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/ritastar"]
