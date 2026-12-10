#!/usr/bin/env python3
"""
Hadoop Streaming Combiner for Montgomery County 911 Benchmark (Phase 3A).

Aggregates local (sum_hour, count) per (twp|department) key before shuffle.
"""
import sys


def main():
    current_key = None
    sum_hour = 0
    total_count = 0

    for line in sys.stdin:
        line = line.strip()
        if not line or "\t" not in line:
            continue

        key, val = line.split("\t", 1)
        try:
            h_str, c_str = val.split(",", 1)
            h = int(h_str)
            c = int(c_str)
        except ValueError:
            continue

        if key == current_key:
            sum_hour += h
            total_count += c
        else:
            if current_key is not None:
                print(f"{current_key}\t{sum_hour},{total_count}")
            current_key = key
            sum_hour = h
            total_count = c

    if current_key is not None:
        print(f"{current_key}\t{sum_hour},{total_count}")


if __name__ == "__main__":
    main()