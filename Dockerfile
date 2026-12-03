FROM golang:1.26.4-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /warehouse ./cmd/warehouse

FROM alpine:3.22
WORKDIR /app
COPY --from=build /warehouse .
USER 65534:65534
ENTRYPOINT ["/app/warehouse"]
