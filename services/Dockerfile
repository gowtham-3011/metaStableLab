# One image, six binaries. All services share the internal/ packages, so a
# single multi-stage build is simpler and faster than six images.
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ \
      ./loadgen ./gateway ./app ./cache ./db ./faultproxy

# Static binaries need nothing else: no shell, no libc, tiny attack surface.
FROM scratch
COPY --from=build /out/ /bin/
