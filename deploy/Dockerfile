FROM golang:1.25-trixie AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd cmd
COPY internal internal
COPY migrations migrations
ARG VERSION=dev
ARG COMMIT=none
RUN CGO_ENABLED=1 go build -trimpath -ldflags "-s -w -X main.version=$VERSION -X main.commit=$COMMIT" -o /cairn ./cmd/cairn

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 cairn \
 && install -d -o cairn /var/lib/cairn
COPY --from=build /cairn /usr/local/bin/cairn
USER cairn
ENTRYPOINT ["cairn"]
CMD ["serve"]
