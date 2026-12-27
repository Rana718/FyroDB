#!/usr/bin/env python3
"""The blocking checks with 1,000 waiting clients.

    FYRODB_PORT=8000 python3 tests/e2e/python/blocking_stress_1000.py
"""
from blocking_e2e import main

if __name__ == "__main__":
    main(1000)
