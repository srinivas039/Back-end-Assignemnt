"""
Utility functions for QueueCTL.
"""
import json
import sys
from typing import Dict, Any, Optional
from datetime import datetime


def parse_job_json(job_str: str) -> Dict[str, Any]:
    """Parse job JSON string."""
    try:
        job = json.loads(job_str)
        if not isinstance(job, dict):
            raise ValueError("Job must be a JSON object")
        return job
    except json.JSONDecodeError as e:
        print(f"Error: Invalid JSON - {e}", file=sys.stderr)
        sys.exit(1)
    except Exception as e:
        print(f"Error: {e}", file=sys.stderr)
        sys.exit(1)


def validate_job(job: Dict[str, Any]) -> bool:
    """Validate job structure."""
    required_fields = ["id", "command"]
    for field in required_fields:
        if field not in job:
            print(f"Error: Missing required field '{field}'", file=sys.stderr)
            return False
    return True


def format_datetime(dt_str: Optional[str]) -> str:
    """Format ISO datetime string for display."""
    if not dt_str:
        return "N/A"
    try:
        dt = datetime.fromisoformat(dt_str.replace("Z", "+00:00"))
        return dt.strftime("%Y-%m-%d %H:%M:%S")
    except:
        return dt_str


def format_duration(seconds: float) -> str:
    """Format duration in seconds to human-readable string."""
    if seconds < 60:
        return f"{seconds:.1f}s"
    elif seconds < 3600:
        return f"{seconds/60:.1f}m"
    else:
        return f"{seconds/3600:.1f}h"


def get_worker_pids() -> list:
    """Get PIDs of running worker processes (optional, requires psutil)."""
    try:
        import psutil
        import os
        
        current_pid = os.getpid()
        worker_pids = []
        
        for proc in psutil.process_iter(['pid', 'name', 'cmdline']):
            try:
                if proc.info['pid'] == current_pid:
                    continue
                cmdline = proc.info.get('cmdline', [])
                if cmdline and 'worker' in ' '.join(cmdline).lower():
                    worker_pids.append(proc.info['pid'])
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass
        
        return worker_pids
    except ImportError:
        # psutil not available, return empty list
        return []
