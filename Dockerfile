# The operator image: cmd/oss-operator on scratch.
ARG GO_BASE=docker.io/library/golang:1.23.12@sha256:60deed95d3888cc5e4d9ff8a10c54e5edc008c6ae3fba6187be6fb592e19e8c0
FROM ${GO_BASE} AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOTOOLCHAIN=local
COPY go.mod go.sum ./
RUN go mod download
COPY api ./api
COPY internal ./internal
COPY cmd/oss-operator ./cmd/oss-operator
RUN go build -mod=readonly -trimpath -o /oss-operator ./cmd/oss-operator

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /oss-operator /oss-operator
USER 65532:65532
ENTRYPOINT ["/oss-operator"]
