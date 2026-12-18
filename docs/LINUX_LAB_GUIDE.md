# Isolated Linux / Docker / Mininet Transport Lab Guide

This guide explains how to run kernel-level Linux experiments (`tc qdisc netem`, `ss -ti`, `nstat`, `pidstat`, `tcpdump`, and isolated E7 SYN-flood / `tcp_syncookies` validation) safely inside an **isolated lab network with zero external connectivity**.

---

## 1. Mandatory Ethics & Isolation Rule

> **CRITICAL**: Never run `hping3`, SYN floods, or connection-exhaustion scripts against any university, production, or internet-connected network. Only use `labnet/docker-compose.isolated.yml` (which enforces `internal: true` on `10.99.0.0/16`) or `labnet/mininet_topo.py` (which creates an unbridged virtual switch with no host NAT).

---

## 2. Running the Isolated Docker Lab

1. Start Docker Desktop / Linux `dockerd` and build the isolated topology:
   ```bash
   docker compose -f labnet/docker-compose.isolated.yml up -d --build
   ```
2. Verify external isolation (this `ping` to `8.8.8.8` **must fail** with `Network is unreachable`):
   ```bash
   docker exec isolated_security_tester ping -c 1 8.8.8.8 || echo "ISOLATION VERIFIED"
   ```
3. Verify `tc qdisc netem` path profiles on Campus (`10.99.1.10`), Hostel (`10.99.2.10`), and Mobile (`10.99.3.10`):
   ```bash
   docker exec campus_nat_clients tc qdisc show dev eth0
   docker exec hostel_clients tc qdisc show dev eth0
   docker exec mobile_clients tc qdisc show dev eth0
   ```
4. Capture kernel transport counters (`ss -s`, `ss -ti`, `nstat`, `/proc/net/sockstat`, `.pcap`) during a load burst:
   ```bash
   docker exec -d exam_server_lab sh labnet/capture_evidence.sh e2_linux_burst 9000 20
   docker exec campus_nat_clients python loadgen/simulator.py --host 10.99.0.10 --port 9000 --clients 1000 --arrival-sec 10
   ```
5. Run Isolated E7 SYN-Flood Hardening Comparison (`tcp_syncookies=0` vs `tcp_syncookies=1`):
   ```bash
   # Without SYN cookies
   docker exec exam_server_lab sysctl -w net.ipv4.tcp_syncookies=0
   docker exec -d exam_server_lab sh labnet/capture_evidence.sh e7_syn_nocookies 9000 15
   docker exec -d isolated_security_tester hping3 -S -p 9000 --flood -c 15000 10.99.0.10
   docker exec campus_nat_clients python loadgen/simulator.py --host 10.99.0.10 --port 9000 --clients 200 --arrival-sec 3

   # With SYN cookies enabled
   docker exec exam_server_lab sysctl -w net.ipv4.tcp_syncookies=1
   docker exec -d exam_server_lab sh labnet/capture_evidence.sh e7_syn_cookies 9000 15
   docker exec -d isolated_security_tester hping3 -S -p 9000 --flood -c 15000 10.99.0.10
   docker exec campus_nat_clients python loadgen/simulator.py --host 10.99.0.10 --port 9000 --clients 200 --arrival-sec 3
   ```
6. Tear down the isolated lab cleanly:
   ```bash
   docker compose -f labnet/docker-compose.isolated.yml down
   ```

---

## 3. Running the Mininet Reference Topology (Ubuntu VM)

```bash
sudo apt-get install -y mininet openvswitch-switch iproute2 sysstat tcpdump hping3
sudo python3 labnet/mininet_topo.py
```

Inside the `mininet>` prompt:
```text
mininet> exam_srv python3 server/server_async.py --host 10.99.0.10 --port 9000 --backlog 2048 &
mininet> exam_srv sh labnet/capture_evidence.sh mininet_e6 9000 25 &
mininet> lab_nat python3 loadgen/simulator.py --host 10.99.0.10 --port 9000 --clients 1000 &
mininet> hostel python3 loadgen/simulator.py --host 10.99.0.10 --port 9000 --clients 600 &
mininet> mobile python3 loadgen/simulator.py --host 10.99.0.10 --port 9000 --clients 400
```
