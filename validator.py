#!/usr/bin/env python3
"""Compatibility entry point for the consistent-hash remap validator."""

from hash_ring_validator.acceptance import main


if __name__ == "__main__":
    raise SystemExit(main())
