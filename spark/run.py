"""Entry point for spark-submit: run.py <job> [options]."""
import importlib
import sys

if __name__ == "__main__":
    job = sys.argv.pop(1)
    importlib.import_module(f"riskbytes.jobs.{job}").main()
