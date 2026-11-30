# syntax=docker/dockerfile:1
FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS builder

WORKDIR /workspace

COPY go.mod go.sum ./
RUN go mod download

COPY cmd/ cmd/
COPY internal/ internal/

ARG TARGETOS=linux
ARG TARGETARCH=amd64
ARG VERSION=dev
ARG COMMIT=unknown
ARG BUILD_TIME=unknown

RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath \
    -ldflags="-s -w -X github.com/dynamia-ai/kube-image-watch/internal/version.Version=${VERSION} -X github.com/dynamia-ai/kube-image-watch/internal/version.Commit=${COMMIT} -X github.com/dynamia-ai/kube-image-watch/internal/version.BuildTime=${BUILD_TIME}" \
    -o /out/kube-image-watch ./cmd/kube-image-watch

FROM gcr.io/distroless/static-debian12:nonroot

WORKDIR /
COPY --from=builder /out/kube-image-watch /kube-image-watch

USER 65532:65532
EXPOSE 8080

ENTRYPOINT ["/kube-image-watch"]
CMD ["watch", "--config", "/etc/kube-image-watch/config.yaml"]
