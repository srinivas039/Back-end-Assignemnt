#!/usr/bin/env python3
"""
QueueCTL - CLI-based background job queue system
Main entry point for the CLI application.
"""
import click
import json
import sys
import os
from tabulate import tabulate
from storage import Storage
from job_manager import JobManager
from worker import WorkerManager
from utils import parse_job_json, validate_job, format_datetime


# Global storage instance
storage = Storage()
job_manager = JobManager(storage)
worker_manager = WorkerManager(storage)


@click.group()
@click.version_option(version="1.0.0")
def cli():
    """QueueCTL - CLI-based background job queue system."""
    pass


@cli.command()
@click.argument('job_json', required=False)
@click.option('--file', '-f', type=click.Path(exists=True), help='Read job JSON from file')
def enqueue(job_json, file):
    """Enqueue a new job to the queue.
    
    JOB_JSON: JSON string with job data (id, command, max_retries optional)
    
    Examples:
        queuectl enqueue '{"id":"job1","command":"echo hello"}'
        queuectl enqueue --file job.json
        echo '{"id":"job1","command":"echo hello"}' | queuectl enqueue
    """
    if file:
        # Read from file
        with open(file, 'r') as f:
            job_json = f.read().strip()
    elif not job_json:
        # Try to read from stdin
        job_json = sys.stdin.read().strip()
    
    if not job_json:
        click.echo("Error: No job data provided. Use --file or provide JSON string.", err=True)
        sys.exit(1)
    
    job_data = parse_job_json(job_json)
    
    # Extract fields
    job_id = job_data.get("id")
    command = job_data.get("command")
    max_retries = job_data.get("max_retries")
    
    if not job_id or not command:
        click.echo("Error: 'id' and 'command' are required fields", err=True)
        sys.exit(1)
    
    # Check if job already exists
    existing = storage.get_job(job_id)
    if existing:
        click.echo(f"Error: Job '{job_id}' already exists", err=True)
        sys.exit(1)
    
    # Enqueue the job
    job = job_manager.enqueue_job(job_id, command, max_retries)
    click.echo(f"Job '{job_id}' enqueued successfully")
    click.echo(f"  Command: {command}")
    click.echo(f"  Max retries: {job['max_retries']}")


@cli.group()
def worker():
    """Manage worker processes."""
    pass


@worker.command()
@click.option('--count', default=1, type=int, help='Number of workers to start')
def start(count):
    """Start one or more worker processes."""
    if count < 1:
        click.echo("Error: Count must be at least 1", err=True)
        sys.exit(1)
    
    click.echo(f"Starting {count} worker(s)...")
    worker_manager.start_workers(count)
    click.echo(f"Started {count} worker(s). Use 'queuectl worker stop' to stop them.")


@worker.command()
def stop():
    """Stop all running worker processes gracefully."""
    worker_manager.stop_workers()


@cli.command()
def status():
    """Show summary of all job states and active workers."""
    stats = storage.get_stats()
    active_workers = worker_manager.get_active_workers()
    
    click.echo("\n=== QueueCTL Status ===\n")
    
    # Job statistics
    click.echo("Job Statistics:")
    table = [
        ["Pending", stats.get("pending", 0)],
        ["Processing", stats.get("processing", 0)],
        ["Completed", stats.get("completed", 0)],
        ["Failed", stats.get("failed", 0)],
        ["Dead (DLQ)", stats.get("dead", 0)],
        ["Total", sum(stats.values())]
    ]
    click.echo(tabulate(table, headers=["State", "Count"], tablefmt="grid"))
    
    # Worker information
    click.echo(f"\nActive Workers: {active_workers}")
    
    click.echo()


@cli.command()
@click.option('--state', type=click.Choice(['pending', 'processing', 'completed', 'failed', 'dead']), 
              help='Filter jobs by state')
def list(state):
    """List jobs, optionally filtered by state."""
    jobs = storage.list_jobs(state)
    
    if not jobs:
        click.echo("No jobs found" + (f" with state '{state}'" if state else ""))
        return
    
    table = []
    for job in jobs:
        table.append([
            job["id"],
            job["command"][:50] + ("..." if len(job["command"]) > 50 else ""),
            job["state"],
            f"{job['attempts']}/{job['max_retries']}",
            format_datetime(job["created_at"]),
            format_datetime(job["updated_at"])
        ])
    
    headers = ["ID", "Command", "State", "Attempts", "Created", "Updated"]
    click.echo(tabulate(table, headers=headers, tablefmt="grid"))


@cli.group()
def dlq():
    """Manage Dead Letter Queue."""
    pass


@dlq.command()
def list():
    """List all jobs in the Dead Letter Queue."""
    jobs = storage.list_jobs("dead")
    
    if not jobs:
        click.echo("No jobs in Dead Letter Queue")
        return
    
    table = []
    for job in jobs:
        error = job.get("error_message", "N/A")
        if error and len(error) > 50:
            error = error[:50] + "..."
        table.append([
            job["id"],
            job["command"][:40] + ("..." if len(job["command"]) > 40 else ""),
            f"{job['attempts']}/{job['max_retries']}",
            format_datetime(job["created_at"]),
            error
        ])
    
    headers = ["ID", "Command", "Attempts", "Created", "Error"]
    click.echo(tabulate(table, headers=headers, tablefmt="grid"))


@dlq.command()
@click.argument('job_id')
def retry(job_id):
    """Retry a job from the Dead Letter Queue."""
    if job_manager.retry_dlq_job(job_id):
        click.echo(f"Job '{job_id}' moved back to pending queue")
    else:
        click.echo(f"Error: Job '{job_id}' not found in DLQ or invalid", err=True)
        sys.exit(1)


@cli.group()
def config():
    """Manage configuration."""
    pass


@config.command()
@click.argument('key')
@click.argument('value')
def set(key, value):
    """Set a configuration value.
    
    KEY: Configuration key (max-retries, backoff-base, poll-interval)
    VALUE: Configuration value
    """
    # Map CLI keys to storage keys
    key_map = {
        "max-retries": "max_retries",
        "backoff-base": "backoff_base",
        "poll-interval": "poll_interval"
    }
    
    storage_key = key_map.get(key, key.replace("-", "_"))
    
    # Validate value
    if key in ["max-retries"]:
        try:
            int(value)
        except ValueError:
            click.echo(f"Error: '{key}' must be an integer", err=True)
            sys.exit(1)
    elif key in ["backoff-base", "poll-interval"]:
        try:
            float(value)
        except ValueError:
            click.echo(f"Error: '{key}' must be a number", err=True)
            sys.exit(1)
    
    storage.set_config(storage_key, value)
    click.echo(f"Configuration '{key}' set to '{value}'")


@config.command()
@click.argument('key', required=False)
def get(key):
    """Get configuration value(s).
    
    KEY: Optional configuration key. If omitted, shows all config.
    """
    if key:
        # Map CLI keys to storage keys
        key_map = {
            "max-retries": "max_retries",
            "backoff-base": "backoff_base",
            "poll-interval": "poll_interval"
        }
        storage_key = key_map.get(key, key.replace("-", "_"))
        value = storage.get_config(storage_key)
        if value:
            click.echo(value)
        else:
            click.echo(f"Error: Configuration key '{key}' not found", err=True)
            sys.exit(1)
    else:
        # Show all config
        configs = storage.get_all_config()
        if not configs:
            click.echo("No configuration found")
            return
        
        table = []
        reverse_map = {
            "max_retries": "max-retries",
            "backoff_base": "backoff-base",
            "poll_interval": "poll-interval"
        }
        for k, v in configs.items():
            display_key = reverse_map.get(k, k)
            table.append([display_key, v])
        
        click.echo(tabulate(table, headers=["Key", "Value"], tablefmt="grid"))


if __name__ == "__main__":
    cli()
