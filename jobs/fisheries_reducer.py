
#!/usr/bin/env python3

import sys
from decimal import Decimal, InvalidOperation

current_key = None
current_total = Decimal("0")

def emit_result(key, total):
    if key is not None:
        print(f"{key}\t{total}")

for line in sys.stdin:
    line = line.strip()

    if not line:
        continue

    try:
        key, value_text = line.split("\t", 1)
        value = Decimal(value_text)

        if not value.is_finite():
            continue

        if key == current_key:
            current_total += value
        else:
            emit_result(current_key, current_total)
            current_key = key
            current_total = value

    except (ValueError, InvalidOperation):
        print("Invalid mapper output skipped", file=sys.stderr)

emit_result(current_key, current_total)
