#!/usr/bin/env python3
"""
Hadoop Streaming Mapper for Montgomery County 911 Benchmark (Phase 3A).

Input CSV columns (911_bench_*.csv):
  0: twp, 1: department, 2: incident_subtype, 3: zip, 4: year,
  5: month, 6: hour, 7: is_weekend, 8: lat, 9: lng

Emits:
  <twp>|<department>\t<hour>,1
"""
import csv
import sys


def main():
    reader = csv.reader(sys.stdin)
    for row in reader:
        if not row or len(row) < 7:
            continue

        # Skip header row in whichever split contains it
        if row[0].strip().lower() == "twp" and row[1].strip().lower() == "department":
            continue

        twp = row[0].strip().upper() or "UNKNOWN"
        dept = row[1].strip().upper()
        hour_str = row[6].strip()

        if not dept or not hour_str:
            continue

        try:
            hour = int(float(hour_str))
        except ValueError:
            continue

        print(f"{twp}|{dept}\t{hour},1")


if __name__ == "__main__":
    main()