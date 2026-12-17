FROM golang:1.25 AS build

WORKDIR /temp

COPY . .

RUN go mod download

RUN CGO_ENABLED=0 GOOS=linux go build -o app

FROM alpine:latest

WORKDIR /

COPY --from=build /temp/app /cloud-madcim

ENTRYPOINT ["/cloud-madcim"]
