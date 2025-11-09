"""
Job Manager - Handles job lifecycle, state transitions, and retry logic.
"""
import subprocess
import time
from datetime import datetime, timedelta
from typing import Optional, Dict
from storage import Storage


class JobManager:
    """Manages job execution, retries, and state transitions."""
    
    def __init__(self, storage: Storage):
        self.storage = storage
    
    def enqueue_job(self, job_id: str, command: str, max_retries: Optional[int] = None) -> Dict:
        """Enqueue a new job."""
        if max_retries is None:
            max_retries = int(self.storage.get_config("max_retries", "3"))
        
        return self.storage.create_job(job_id, command, max_retries)
    
    def execute_job(self, job: Dict, worker_id: str) -> bool:
        """Execute a job and handle state transitions."""
        job_id = job["id"]
        
        # Lock the job
        if not self.storage.lock_job(job_id, worker_id):
            return False
        
        try:
            # Execute the command
            result = subprocess.run(
                job["command"],
                shell=True,
                capture_output=True,
                text=True,
                timeout=300  # 5 minute timeout
            )
            
            attempts = job["attempts"] + 1
            self.storage.update_job(job_id, attempts=attempts)
            
            if result.returncode == 0:
                # Success
                self.storage.update_job(
                    job_id,
                    state="completed",
                    error_message=None
                )
                return True
            else:
                # Failure - handle retry
                error_msg = result.stderr or result.stdout or "Command failed"
                self._handle_job_failure(job_id, attempts, error_msg)
                return False
                
        except subprocess.TimeoutExpired:
            attempts = job["attempts"] + 1
            self.storage.update_job(job_id, attempts=attempts)
            self._handle_job_failure(job_id, attempts, "Job execution timeout")
            return False
        except Exception as e:
            attempts = job["attempts"] + 1
            self.storage.update_job(job_id, attempts=attempts)
            self._handle_job_failure(job_id, attempts, str(e))
            return False
        finally:
            self.storage.unlock_job(job_id)
    
    def _handle_job_failure(self, job_id: str, attempts: int, error_message: str):
        """Handle job failure - retry or move to DLQ."""
        job = self.storage.get_job(job_id)
        if not job:
            return
        
        max_retries = job["max_retries"]
        
        if attempts >= max_retries:
            # Move to DLQ
            self.storage.update_job(
                job_id,
                state="dead",
                error_message=error_message
            )
        else:
            # Schedule retry with exponential backoff
            backoff_base = float(self.storage.get_config("backoff_base", "2"))
            delay_seconds = backoff_base ** attempts
            next_retry = datetime.utcnow() + timedelta(seconds=delay_seconds)
            
            self.storage.update_job(
                job_id,
                state="failed",
                error_message=error_message,
                next_retry_at=next_retry.isoformat() + "Z"
            )
    
    def get_next_job(self) -> Optional[Dict]:
        """Get next available job for processing."""
        return self.storage.get_next_pending_job()
    
    def retry_dlq_job(self, job_id: str) -> bool:
        """Retry a job from DLQ by resetting its state."""
        job = self.storage.get_job(job_id)
        if not job or job["state"] != "dead":
            return False
        
        self.storage.update_job(
            job_id,
            state="pending",
            attempts=0,
            error_message=None,
            next_retry_at=None
        )
        return True
