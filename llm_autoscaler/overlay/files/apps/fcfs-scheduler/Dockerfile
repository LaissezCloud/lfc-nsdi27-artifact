# The market (exchange_app): a static Go binary on Alpine. deploy/compose.yaml
# runs it as "./app --clustconf cluster.json" from /, on port 4000.

FROM golang:1.25 AS compile
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /out/app .

FROM alpine:latest
WORKDIR /
COPY --from=compile /out/app /app
EXPOSE 4000
CMD ["/app"]
