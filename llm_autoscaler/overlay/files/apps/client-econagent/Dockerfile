FROM golang:1.25 AS build
WORKDIR /src
COPY . .
RUN go mod download
ARG TARGET=cmd/demo-app
RUN CGO_ENABLED=0 GOOS=linux go build -o /out/econagent "./${TARGET}"

FROM alpine:latest
COPY --from=build /out/econagent /econagent
EXPOSE 8080
ENTRYPOINT ["/econagent"]
