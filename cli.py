"""
CLI — self-serve pipeline creation, execution, and observability.
"""
import argparse
import datetime
import sys

from pipeline import build_pipeline, SAMPLE_EVENTS
from backfill import BackfillEngine
from dag_engine import DAG, Task, DAGRunner
from monitoring import PipelineMonitor, SLADefinition


def cmd_run(args):
    """Run the full pipeline once."""
    print("Running data pipeline...")
    dag, monitor = build_pipeline(SAMPLE_EVENTS)
    runner = DAGRunner(dag)
    results = runner.run()
    report = monitor.evaluate(results)
    monitor.print_report(report)
    if not report.healthy:
        sys.exit(1)


def cmd_status(args):
    """Print pipeline task status summary (last run)."""
    print("Running pipeline to show status...")
    dag, monitor = build_pipeline(SAMPLE_EVENTS)
    runner = DAGRunner(dag)
    results = runner.run()
    print(f"\nTask Results:")
    for task_id, result in results.items():
        print(f"  {task_id:<30} {result.status.value:<20} {result.duration_ms:.1f}ms")


def cmd_backfill(args):
    """Backfill pipeline over a date range."""
    try:
        start = datetime.date.fromisoformat(args.start)
        end = datetime.date.fromisoformat(args.end)
    except ValueError as e:
        print(f"Invalid date: {e}")
        sys.exit(1)

    if end < start:
        print("--end must be >= --start")
        sys.exit(1)

    def dag_factory(partition_date: datetime.date):
        dag, _ = build_pipeline(SAMPLE_EVENTS, partition_date=str(partition_date))
        return dag

    engine = BackfillEngine(dag_factory, skip_succeeded=not args.force)
    print(f"Backfilling {start} → {end}...")
    engine.run(start, end)
    summary = engine.summary()
    print(f"\nBackfill Summary: {summary['succeeded']}/{summary['total_partitions']} partitions succeeded")
    if summary["failed_dates"]:
        print(f"Failed dates: {summary['failed_dates']}")


def cmd_validate(args):
    """Run DAG structure validation only."""
    dag, _ = build_pipeline(SAMPLE_EVENTS)
    try:
        dag.validate()
        order = dag.topological_order()
        print(f"DAG '{dag.dag_id}' is VALID")
        print(f"Execution order: {' -> '.join(order)}")
    except Exception as e:
        print(f"DAG INVALID: {e}")
        sys.exit(1)


def main():
    parser = argparse.ArgumentParser(
        description="Data Pipeline Orchestration CLI",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Commands:
  run       Run the full pipeline once
  status    Show task execution status
  backfill  Re-run pipeline over a date range
  validate  Validate DAG structure without executing
        """
    )
    subparsers = parser.add_subparsers(dest="command")

    subparsers.add_parser("run", help="Run the full pipeline")
    subparsers.add_parser("status", help="Show task status from last run")

    backfill_p = subparsers.add_parser("backfill", help="Backfill over a date range")
    backfill_p.add_argument("--start", required=True, help="Start date (YYYY-MM-DD)")
    backfill_p.add_argument("--end", required=True, help="End date (YYYY-MM-DD)")
    backfill_p.add_argument("--force", action="store_true", help="Re-run already succeeded partitions")

    subparsers.add_parser("validate", help="Validate DAG structure")

    args = parser.parse_args()

    if args.command == "run":
        cmd_run(args)
    elif args.command == "status":
        cmd_status(args)
    elif args.command == "backfill":
        cmd_backfill(args)
    elif args.command == "validate":
        cmd_validate(args)
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
