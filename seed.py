"""Seed local simulated ingestion sources."""
from pathlib import Path

import db as database

ROOT = Path(__file__).parent


def seed():
    blacklist = ROOT / "ip_blacklist.txt"
    if not blacklist.exists():
        blacklist.write_text(
            "203.0.113.10\n198.51.100.25\n192.0.2.44\n",
            encoding="utf-8")

    con = database.connection("assets")
    con.execute("""CREATE TABLE IF NOT EXISTS company_machines(
        hostname TEXT PRIMARY KEY, ip TEXT UNIQUE, owner TEXT,
        criticality TEXT, environment TEXT)""")
    con.executemany(
        "INSERT INTO company_machines VALUES (?,?,?,?,?) "
        "ON CONFLICT(hostname) DO UPDATE SET ip=excluded.ip,"
        "owner=excluded.owner,criticality=excluded.criticality,"
        "environment=excluded.environment",
        [
            ("web-01", "10.0.1.20", "SOC", "high", "production"),
            ("db-01", "10.0.1.30", "DBA", "critical", "production"),
            ("workstation-42", "10.0.2.42", "IT", "medium", "internal"),
        ])
    con.commit()
    con.close()
    return str(blacklist), str(ROOT / "assets.db")


if __name__ == "__main__":
    print("Seeded:", *seed())
