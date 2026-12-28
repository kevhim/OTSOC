FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY hmi_client.py scada_client.py ews_client.py scenarios_normal.py test_normal_scenarios.py scenarios_abnormal.py test_abnormal_scenarios.py ./

RUN addgroup --system --gid 10001 otsoc && adduser --system --uid 10001 --ingroup otsoc otsoc && chown -R 10001:10001 /app
USER 10001:10001

ENV PYTHONUNBUFFERED=1

HEALTHCHECK --interval=5s --timeout=3s --start-period=5s --retries=5 \
  CMD test -f /tmp/sim_healthy
