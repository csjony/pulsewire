# One image holds the three services; pick one with the command.
FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ingest ./cmd/ingest \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/sink ./cmd/sink \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/query ./cmd/query

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ /
USER nonroot:nonroot
EXPOSE 8080 8081 9090
ENTRYPOINT []
CMD ["/ingest"]
