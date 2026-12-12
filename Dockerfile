# One image, three binaries: flashsale (API + workers), mockpsp, loadgen.
FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/flashsale ./cmd/flashsale && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/mockpsp ./cmd/mockpsp && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/loadgen ./cmd/loadgen

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ /usr/local/bin/
USER nonroot
ENTRYPOINT ["/usr/local/bin/flashsale"]
