FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY plc_server.py .

ENV PYTHONUNBUFFERED=1 \
    PLC_HOST=0.0.0.0 \
    PLC_PORT=5020

EXPOSE 5020

HEALTHCHECK --interval=5s --timeout=3s --start-period=5s --retries=5 \
  CMD python3 -c "import os, socket; s = socket.create_connection(('127.0.0.1', int(os.getenv('PLC_PORT', '5020'))), timeout=2); s.close()"

CMD ["python3", "plc_server.py"]
