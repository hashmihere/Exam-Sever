"""Unit tests for NAT-aware connection/rate limiting versus naive per-IP lockout."""

from __future__ import annotations

import unittest

from server.config import ServerConfig
from server.limits import OverloadAndLimitController


class TestNATAwareLimits(unittest.TestCase):
    def test_campus_nat_shared_ip_admits_hundreds_of_authenticated_students(self) -> None:
        """Verifies Section 2.4: 200 students behind 1 campus NAT IP are NOT locked out."""
        cfg = ServerConfig(
            max_connections=1000,
            pre_auth_max_conns_per_ip=250,
            pre_auth_conn_burst_per_ip=250,
            max_conns_per_session=2,
        )
        lim = OverloadAndLimitController(cfg)
        nat_ip = "203.0.113.10"

        tokens = []
        for i in range(200):
            ok, reason = lim.try_admit_connection(nat_ip)
            self.assertTrue(ok, f"Student {i} failed pre-auth admit: {reason}")
            tok = f"tok_{i:04d}"
            up_ok, up_reason = lim.upgrade_to_authenticated(nat_ip, tok)
            self.assertTrue(up_ok, up_reason)
            tokens.append(tok)

        # Because authenticated sockets left `pre_auth_per_ip`, pre-auth count is back to 0!
        self.assertEqual(lim.pre_auth_per_ip[nat_ip], 0)
        self.assertEqual(lim.total_connections, 200)

        # However, a single session cannot open more than `max_conns_per_session` (2) sockets
        lim.try_admit_connection(nat_ip)
        self.assertEqual(lim.upgrade_to_authenticated(nat_ip, tokens[0])[0], True)  # 2nd socket ok (reconnect overlap)
        lim.try_admit_connection(nat_ip)
        self.assertEqual(lim.upgrade_to_authenticated(nat_ip, tokens[0]), (False, "SESSION_MAX_CONNECTIONS"))

    def test_naive_per_ip_limit_locks_out_campus_nat_lab(self) -> None:
        """Demonstrates why naive per-IP limits fail for NAT-ed university labs (E7)."""
        cfg = ServerConfig(naive_strict_per_ip_limit=10)
        lim = OverloadAndLimitController(cfg)
        nat_ip = "203.0.113.10"

        for i in range(10):
            ok, _ = lim.try_admit_connection(nat_ip)
            self.assertTrue(ok)
            lim.upgrade_to_authenticated(nat_ip, f"sess_{i}")

        # 11th student behind same NAT gateway is locked out!
        ok11, reason11 = lim.try_admit_connection(nat_ip)
        self.assertFalse(ok11)
        self.assertEqual(reason11, "NAIVE_PER_IP_LIMIT")


if __name__ == "__main__":
    unittest.main()
