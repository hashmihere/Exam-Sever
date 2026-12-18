"""
Mininet Isolated Reference Topology (`labnet/mininet_topo.py`) — Section 3.2 & E7.

Implements the exact topology from Assignment 3 Page 4:
    Lab clients (NAT group) ----\
    Hostel clients --------------+-- [campus switch/router] === uplink === [exam server]
    Mobile clients (loss/delay) -/
    [attacker host: isolated lab only]

Safety check: Creates an isolated virtual OpenFlow network with NO NAT to the host's
physical NIC, ensuring security tests (E7) cannot leak onto any university or public network.
"""

from __future__ import annotations

import sys


def build_and_run_mininet() -> None:
    try:
        from mininet.cli import CLI
        from mininet.link import TCLink
        from mininet.log import info, setLogLevel
        from mininet.net import Mininet
        from mininet.node import OVSBridge
        from mininet.topo import Topo
    except ImportError:
        print(
            "Mininet is only available on Linux with `apt install mininet`.\n"
            "See docs/LINUX_LAB_GUIDE.md or use labnet/docker-compose.isolated.yml."
        )
        sys.exit(1)

    class ExamReferenceTopo(Topo):
        def build(self) -> None:
            sw = self.addSwitch("s1")
            server = self.addHost("exam_srv", ip="10.99.0.10/16")

            # Campus switch/router uplink to exam server (200 Mbps, 1 ms)
            self.addLink(sw, server, cls=TCLink, bw=200, delay="1ms", max_queue_size=2000)

            # 1. Campus Lab NAT Gateway (50% clients behind 1 shared NAT IP 10.99.1.10)
            lab_nat = self.addHost("lab_nat", ip="10.99.1.10/16")
            self.addLink(lab_nat, sw, cls=TCLink, bw=100, delay="2ms", loss=0)

            # 2. Hostel Broadband Host Group (30% share: 10 Mbps, 15 ms, 0.1% loss)
            hostel = self.addHost("hostel", ip="10.99.2.10/16")
            self.addLink(hostel, sw, cls=TCLink, bw=10, delay="15ms", loss=0.1)

            # 3. Mobile Data Host Group (20% share: 2 Mbps, 60 ms, 20 ms jitter, 2% loss)
            mobile = self.addHost("mobile", ip="10.99.3.10/16")
            self.addLink(mobile, sw, cls=TCLink, bw=2, delay="60ms", jitter="20ms", loss=2)

            # 4. Isolated Security Tester Host (isolated lab only, no external connectivity)
            attacker = self.addHost("sec_lab", ip="10.99.9.99/16")
            self.addLink(attacker, sw, cls=TCLink, bw=100, delay="2ms")

    setLogLevel("info")
    topo = ExamReferenceTopo()
    net = Mininet(topo=topo, link=TCLink, switch=OVSBridge, controller=None)
    net.start()
    info("*** Isolated Online-Exam Mininet Lab Started (NO external connectivity) ***\n")
    info("*** Server host: exam_srv (10.99.0.10:9000) ***\n")
    CLI(net)
    net.stop()


if __name__ == "__main__":
    build_and_run_mininet()
