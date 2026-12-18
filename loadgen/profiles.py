"""
Client Network & Behavioral Profiles for Exam Load Generation (Section 3.2 & F10).

Implements the three reference student populations from Assignment 3 Table 3.2:
1. Campus Lab (50%): 100 Mbps, 2 ms one-way delay, 0% loss, shared NAT IP.
2. Hostel/Home Broadband (30%): 10 Mbps, 15 ms one-way delay, 0.1% loss, distinct IPs.
3. Mobile Data (20%): 2 Mbps, 60 ms +/- 20 ms jitter, 2.0% loss, flaky connectivity.
"""

from __future__ import annotations

import random
from dataclasses import dataclass


@dataclass(frozen=True)
class ClientGroupProfile:
    name: str
    share: float
    bandwidth_mbps: float
    one_way_delay_ms: float
    jitter_ms: float
    packet_loss_pct: float
    mid_exam_disconnect_prob: float
    shared_nat: bool


CAMPUS_LAB_PROFILE = ClientGroupProfile(
    name="campus_lab",
    share=0.50,
    bandwidth_mbps=100.0,
    one_way_delay_ms=2.0,
    jitter_ms=0.5,
    packet_loss_pct=0.0,
    mid_exam_disconnect_prob=0.01,
    shared_nat=True,
)

HOSTEL_BROADBAND_PROFILE = ClientGroupProfile(
    name="hostel_broadband",
    share=0.30,
    bandwidth_mbps=10.0,
    one_way_delay_ms=15.0,
    jitter_ms=3.0,
    packet_loss_pct=0.1,
    mid_exam_disconnect_prob=0.04,
    shared_nat=False,
)

MOBILE_DATA_PROFILE = ClientGroupProfile(
    name="mobile_data",
    share=0.20,
    bandwidth_mbps=2.0,
    one_way_delay_ms=60.0,
    jitter_ms=20.0,
    packet_loss_pct=2.0,
    mid_exam_disconnect_prob=0.12,
    shared_nat=False,
)

ALL_PROFILES: dict[str, ClientGroupProfile] = {
    CAMPUS_LAB_PROFILE.name: CAMPUS_LAB_PROFILE,
    HOSTEL_BROADBAND_PROFILE.name: HOSTEL_BROADBAND_PROFILE,
    MOBILE_DATA_PROFILE.name: MOBILE_DATA_PROFILE,
}


def profile_for_student_index(index_1_based: int) -> ClientGroupProfile:
    """Deterministic 50% / 30% / 20% group assignment matching `database/seed_db.py`."""
    bucket = (index_1_based - 1) % 10
    if bucket < 5:
        return CAMPUS_LAB_PROFILE
    if bucket < 8:
        return HOSTEL_BROADBAND_PROFILE
    return MOBILE_DATA_PROFILE


def source_ip_for_client(
    index_1_based: int,
    profile: ClientGroupProfile,
    enable_loopback_aliases: bool = True,
) -> str:
    """
    Assigns realistic source loopback IP aliases on 127.0.0.0/8 when testing locally:
    - Campus Lab students ALL share `127.0.1.1` (simulating a single campus NAT gateway IP,
      and avoiding ephemeral port exhaustion across non-lab pools by distributing hostel
      and mobile clients across `127.0.2.1..250` and `127.0.3.1..250`!).
    - Note: If >1,000 campus clients share 1 IP, 1,000 ephemeral ports is well below the
      OS 16,384-60,000 port range; for high-rate per-request E4 tests, extra NAT pool IPs
      can also be toggled.
    """
    if not enable_loopback_aliases:
        return ""
    if profile.shared_nat:
        return "127.0.1.1"
    host_octet = ((index_1_based - 1) % 250) + 1
    if profile.name == "hostel_broadband":
        return f"127.0.2.{host_octet}"
    return f"127.0.3.{host_octet}"


def compute_emulated_link_delay_sec(
    profile: ClientGroupProfile,
    payload_bytes: int,
    rng: random.Random,
) -> float:
    """
    Computes round-trip propagation + jitter + serialization + expected retransmission penalty
    when running user-space heterogeneous path emulation (used on hosts without Linux `tc netem`).
    """
    owd = profile.one_way_delay_ms
    if profile.jitter_ms > 0:
        owd = max(0.5, owd + rng.uniform(-profile.jitter_ms, profile.jitter_ms))
    rtt_ms = 2.0 * owd
    serialization_ms = (payload_bytes * 8.0) / (profile.bandwidth_mbps * 1_000.0)

    # Approximate TCP fast-retransmit / RTO stall when simulated segment loss triggers
    loss_penalty_ms = 0.0
    if profile.packet_loss_pct > 0:
        num_segments = max(1, (payload_bytes + 1459) // 1460)
        for _ in range(num_segments):
            if rng.random() < (profile.packet_loss_pct / 100.0):
                # 85% recovered via 1-RTT fast retransmit, 15% incur RTO (~max(200ms, 2*RTT))
                if rng.random() < 0.85:
                    loss_penalty_ms += rtt_ms
                else:
                    loss_penalty_ms += max(200.0, 2.5 * rtt_ms)
    return (rtt_ms + serialization_ms + loss_penalty_ms) / 1000.0
