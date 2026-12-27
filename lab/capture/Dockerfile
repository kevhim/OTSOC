FROM python:3.12-slim

RUN apt-get update -qq && \
    apt-get install -y --no-install-recommends tcpdump && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pcap_reader.py ./
ENV PYTHONUNBUFFERED=1
