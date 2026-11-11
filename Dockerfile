FROM golang:1.27-alpine AS build
WORKDIR /src
COPY . .
RUN go mod tidy && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags='-s -w' -o /out/plc-collector ./cmd/plc-collector

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/plc-collector /plc-collector
USER 65532:65532
ENTRYPOINT ["/plc-collector"]
