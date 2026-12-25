import argparse
import sys
from pathlib import Path


def main() -> int:
    p = argparse.ArgumentParser(prog="solver-ledger", description=__doc__)
    sub = p.add_subparsers(dest="command", required=True)
    sub.add_parser("run", help="ingest every partition through Dagster, then dbt build")
    e = sub.add_parser("explain", help="why did an auction's winning solutions settle, or not?")
    e.add_argument("auction_id", type=int)
    f = sub.add_parser("faults", help="fault-injection benchmark on a copy of the loaded data")
    f.add_argument("--seeds", type=int, default=5)
    f.add_argument("--out", type=Path, default=Path("reports/faults.json"))
    args = p.parse_args()

    # imported here so `explain` does not pay for Dagster and dbt start-up
    if args.command == "run":
        from .definitions import run_all

        run_all()
    elif args.command == "explain":
        from .explain import explain

        print(explain(args.auction_id))
    else:
        from .faults import run

        report = run(args.out, args.seeds)
        print(
            f"false alarms: {len(report['false_alarms'])} of {report['clean_runs']} clean runs {report['false_alarms']}"
        )
        return 1 if report["false_alarms"] else 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
