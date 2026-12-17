FROM golang:1.27.5 AS go
FROM ubuntu:24.04 AS dev
COPY --from=go /usr/local/go /usr/local/go
ENV PATH="/usr/local/go/bin:/go/bin:$PATH" GOPATH=/go CGO_ENABLED=1
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential ca-certificates git gdal-bin gdal-data libgdal-dev pkg-config \
    && pkg-config --modversion gdal \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src

FROM dev AS builder
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
ARG VCS_REF=unknown
ARG BUILD_DATE=unknown
RUN go build -mod=readonly -trimpath \
    -ldflags="-X main.version=${VERSION} -X main.commit=${VCS_REF} -X main.date=${BUILD_DATE}" \
    -o /hms-mutator .

FROM ubuntu:24.04 AS prod
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates gdal-data gdal-bin \
    && rm -rf /var/lib/apt/lists/* \
    && install -d -o 65532 -g 65532 /app/data /data
COPY --from=builder /hms-mutator /app/hms-mutator
RUN ldd /app/hms-mutator > /tmp/libs && cat /tmp/libs && ! grep -q 'not found' /tmp/libs
USER 65532:65532
CMD ["/app/hms-mutator"]
