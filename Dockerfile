FROM golang:1.27.5-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd cmd
COPY internal internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /inventory ./cmd/inventory

# No shell, no package manager, no libc: one static binary and the CA certificates.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /inventory /inventory
EXPOSE 3002
ENTRYPOINT ["/inventory"]
