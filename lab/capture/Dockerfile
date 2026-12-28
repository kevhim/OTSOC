FROM python:3.12-slim

RUN apt-get update -qq && \
    apt-get install -y --no-install-recommends tcpdump && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pcap_reader.py ./
ENV PYTHONUNBUFFERED=1

RUN addgroup --system --gid 10001 otsoc && adduser --system --uid 10001 --ingroup otsoc otsoc && chown -R 10001:10001 /app
USER 10001:10001
