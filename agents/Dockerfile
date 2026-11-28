FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    requests \
    psutil \
    kubernetes \
    grpcio \
    grpcio-tools \
    cryptography \
    prometheus_client==0.20.0

COPY . .

CMD ["python", "normal_agent.py"]
