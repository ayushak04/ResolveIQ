"""Permanent offline regression entry point; forbid service/provider connections."""
import os
import argparse
from pathlib import Path
import socket
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.chdir(ROOT)
sys.dont_write_bytecode = True
os.environ.update(DATABASE_URL="postgresql+asyncpg://offline:offline@localhost:55432/offline",
                  REDIS_URL="redis://localhost:6379/0", GROQ_API_KEY="offline-placeholder")
os.environ.pop("RESOLVEIQ_TEST_DATABASE_URL", None)
original_connect = socket.socket.connect


def guard(sock, address):
    if isinstance(address, tuple) and address[0] in {"127.0.0.1", "::1"} and address[1] not in {5432, 55432, 6379, 8000, 8501, 8502}:
        return original_connect(sock, address)
    raise AssertionError("Offline tests cannot connect to application services/providers")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("test_names", nargs="*", help="Optional focused unittest modules/classes")
    args = parser.parse_args()
    with patch.object(socket.socket, "connect", guard):
        suite = (unittest.defaultTestLoader.loadTestsFromNames(args.test_names) if args.test_names
            else unittest.defaultTestLoader.discover(str(ROOT / "tests")))
        result = unittest.TextTestRunner(verbosity=2).run(suite)
    raise SystemExit(not result.wasSuccessful())
