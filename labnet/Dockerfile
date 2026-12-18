# Isolated Lab Container Image for Transport-Layer & Security Hardening Experiments
FROM python:3.12-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    iproute2 \
    iputils-ping \
    net-tools \
    procps \
    sysstat \
    tcpdump \
    hping3 \
    iptables \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY . /app

# Raise soft file-descriptor limit notice inside entrypoint scripts
CMD ["python", "server/server_async.py", "--host", "0.0.0.0", "--port", "9000"]
