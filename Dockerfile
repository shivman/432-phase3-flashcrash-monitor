# syntax=docker/dockerfile:1
# One small static image for every service; the subcommand picks the role.
FROM golang:1.26-alpine AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOTOOLCHAIN=local
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN go build -trimpath -ldflags="-s -w" -o /out/flashcrash ./cmd/flashcrash

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/flashcrash /flashcrash
USER nonroot:nonroot
EXPOSE 9100 8080 8090
ENTRYPOINT ["/flashcrash"]
