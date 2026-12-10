# Build context: the repository root.   docker build -f samples/coffee-shop/loyalty-service/Dockerfile .
# The source is go/examples/loyalty (inside the Go module, so CI vets and builds it with the SDK).
FROM golang:1.26 AS build
WORKDIR /src
COPY go ./go
WORKDIR /src/go
RUN CGO_ENABLED=0 go build -o /loyalty ./examples/loyalty

FROM gcr.io/distroless/static-debian12
COPY --from=build /loyalty /loyalty
ENTRYPOINT ["/loyalty"]
