# The market (exchange_app): a static Go binary on Alpine. deploy/compose.yaml
# runs it as "./app --clustconf cluster.json" from /, on port 4000.

FROM golang:1.25@sha256:699337d620559a59b4a2bb298ad59611e535d2ee755a34cf2d2a98f37578dc80 AS compile
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /out/app .

FROM alpine:3.24@sha256:28bd5fe8b56d1bd048e5babf5b10710ebe0bae67db86916198a6eec434943f8b
WORKDIR /
COPY --from=compile /out/app /app
EXPOSE 4000
CMD ["/app"]
