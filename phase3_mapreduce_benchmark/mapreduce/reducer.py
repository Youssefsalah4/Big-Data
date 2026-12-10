#!/usr/bin/env python3
"""
Hadoop Streaming Reducer for Montgomery County 911 Benchmark (Phase 3A).

Aggregates (sum_hour, count) per (twp|department), computes avg_hour = sum_hour / count,
and sorts results descending by total_calls.
"""
import sys


def main():
    current_key = None
    sum_hour = 0
    total_count = 0
    results = []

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
            if current_key is not None and total_count > 0:
                twp, dept = current_key.split("|", 1)
                avg_hour = sum_hour / total_count
                results.append((twp, dept, total_count, sum_hour, avg_hour))
            current_key = key
            sum_hour = h
            total_count = c

    if current_key is not None and total_count > 0:
        twp, dept = current_key.split("|", 1)
        avg_hour = sum_hour / total_count
        results.append((twp, dept, total_count, sum_hour, avg_hour))

    # Sort descending by total_calls (then twp, dept for deterministic tie-breaking)
    results.sort(key=lambda x: (-x[2], x[0], x[1]))

    print("twp\tdepartment\ttotal_calls\tsum_hour\tavg_hour")
    for twp, dept, count, s_hour, avg_h in results:
        print(f"{twp}\t{dept}\t{count}\t{s_hour}\t{avg_h:.6f}")


if __name__ == "__main__":
    main()