# Build context: the repository root (./lc build sends only the two directories copied below).
FROM golang:1.25@sha256:699337d620559a59b4a2bb298ad59611e535d2ee755a34cf2d2a98f37578dc80 AS build
WORKDIR /src
COPY laissezcloud/econadapter laissezcloud/econadapter
COPY evaluation/apps/client-econagent evaluation/apps/client-econagent
WORKDIR /src/evaluation/apps/client-econagent
RUN go mod download
ARG TARGET=cmd/batch-app
RUN CGO_ENABLED=0 GOOS=linux go build -o /out/econagent "./${TARGET}"

FROM alpine:3.24@sha256:28bd5fe8b56d1bd048e5babf5b10710ebe0bae67db86916198a6eec434943f8b
COPY --from=build /out/econagent /econagent
EXPOSE 8080
ENTRYPOINT ["/econagent"]
