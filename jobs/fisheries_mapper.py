
#!/usr/bin/env python3

import sys
from decimal import Decimal, InvalidOperation

for line in sys.stdin:
    line = line.strip()

    if not line:
        continue

    try:
        catch_text, value_text = line.split(",")

        catch = Decimal(catch_text)
        value = Decimal(value_text)

        if not catch.is_finite() or not value.is_finite():
            continue

        print(f"record_count\t1")
        print(f"total_catch_t\t{catch}")
        print(f"total_value_eur\t{value}")

    except (ValueError, InvalidOperation):
        print("Invalid input record skipped", file=sys.stderr)
