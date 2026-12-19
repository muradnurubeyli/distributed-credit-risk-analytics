"""Row parsing for the RDD jobs. Follows the same rules as the Java classes."""
import csv
import math


def split_line(line):
    return next(csv.reader([line]))


def default_pair(fields, category_index, target_index):
    category = fields[category_index] or "UNKNOWN"
    return category, (1, int(fields[target_index]))


def payment_stats(due_day, paid_day, amount_paid):
    """Returns (payments, late payments, days late, paid cents)."""
    delay = int(float(paid_day) - float(due_day)) if due_day and paid_day else 0
    cents = math.floor(float(amount_paid) * 100 + 0.5) if amount_paid else 0
    return 1, int(delay > 0), max(delay, 0), cents


def add_tuples(left, right):
    return tuple(a + b for a, b in zip(left, right))


def to_line(pair):
    key, values = pair
    return "\t".join(map(str, (key, *values)))
