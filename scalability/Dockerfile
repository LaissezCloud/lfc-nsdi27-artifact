# Market (-scaleTest) + wrk + driver in one image. Built by scalability/run.py.
# MARKET_IMAGE is the lfc image that `./lc build` made from laissezcloud/apps/lfc-scheduler.
ARG MARKET_IMAGE
FROM ${MARKET_IMAGE} AS market

FROM alpine:3.24@sha256:28bd5fe8b56d1bd048e5babf5b10710ebe0bae67db86916198a6eec434943f8b
RUN apk add --no-cache wrk=4.2.0-r3 python3=3.14.11-r0
COPY --from=market /app /app
# harness/scripts/eval/scale_common.py expects <root>/experiments/*.lua next to <root>/scripts/eval/
COPY scale_common.py /opt/h/scripts/eval/scale_common.py
COPY experiments/ /opt/h/experiments/
COPY scale_point.py /opt/h/scale_point.py
WORKDIR /opt/h
ENTRYPOINT ["python3", "-u", "/opt/h/scale_point.py"]
