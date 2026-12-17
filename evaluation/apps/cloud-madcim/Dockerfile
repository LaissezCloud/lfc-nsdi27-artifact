FROM golang:1.25@sha256:699337d620559a59b4a2bb298ad59611e535d2ee755a34cf2d2a98f37578dc80 AS build

WORKDIR /temp

COPY laissezcloud/inframap laissezcloud/inframap
COPY evaluation/apps/cloud-madcim evaluation/apps/cloud-madcim

WORKDIR /temp/evaluation/apps/cloud-madcim

RUN go mod download

RUN CGO_ENABLED=0 GOOS=linux go build -o app

FROM alpine:3.24@sha256:28bd5fe8b56d1bd048e5babf5b10710ebe0bae67db86916198a6eec434943f8b

WORKDIR /

COPY --from=build /temp/evaluation/apps/cloud-madcim/app /cloud-madcim

ENTRYPOINT ["/cloud-madcim"]
