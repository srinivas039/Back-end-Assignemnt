"""
Worker process - Executes jobs from the queue.
"""
import os
import signal
import sys
import time
import multiprocessing
from typing import Optional
from job_manager import JobManager
from storage import Storage


class Worker:
    """Worker process that executes jobs from the queue."""
    
    def __init__(self, worker_id: str, storage: Storage, poll_interval: float = 1.0):
        self.worker_id = worker_id
        self.storage = storage
        self.job_manager = JobManager(storage)
        self.poll_interval = poll_interval
        self.running = False
        self.current_job_id: Optional[str] = None
        
        # Setup signal handlers for graceful shutdown
        if sys.platform != "win32":
            signal.signal(signal.SIGINT, self._signal_handler)
            signal.signal(signal.SIGTERM, self._signal_handler)
        else:
            # Windows only supports SIGINT
            signal.signal(signal.SIGINT, self._signal_handler)
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals gracefully."""
        self.running = False
        if self.current_job_id:
            print(f"\n[{self.worker_id}] Finishing current job before shutdown...")
    
    def start(self):
        """Start the worker loop."""
        self.running = True
        print(f"[{self.worker_id}] Worker started (PID: {os.getpid()})")
        
        while self.running:
            try:
                job = self.job_manager.get_next_job()
                
                if job:
                    self.current_job_id = job["id"]
                    print(f"[{self.worker_id}] Processing job: {job['id']} - {job['command']}")
                    
                    self.job_manager.execute_job(job, self.worker_id)
                    
                    self.current_job_id = None
                else:
                    # No jobs available, wait before polling again
                    time.sleep(self.poll_interval)
                    
            except KeyboardInterrupt:
                self.running = False
                break
            except Exception as e:
                print(f"[{self.worker_id}] Error: {e}", file=sys.stderr)
                if self.current_job_id:
                    self.storage.unlock_job(self.current_job_id)
                    self.current_job_id = None
                time.sleep(self.poll_interval)
        
        print(f"[{self.worker_id}] Worker stopped")


def _worker_process_entry(worker_id: str, poll_interval: float):
    """Worker process entry point (module-level for Windows compatibility)."""
    storage = Storage()
    worker = Worker(worker_id, storage, poll_interval)
    worker.start()


class WorkerManager:
    """Manages multiple worker processes."""
    
    def __init__(self, storage: Storage):
        self.storage = storage
        self.workers = {}  # worker_id -> process
    
    def start_workers(self, count: int):
        """Start multiple worker processes."""
        # Use spawn method on Windows for better compatibility
        if sys.platform == "win32":
            multiprocessing.set_start_method("spawn", force=True)
        
        for i in range(count):
            worker_id = f"worker-{i+1}"
            poll_interval = float(self.storage.get_config("poll_interval", "1"))
            
            process = multiprocessing.Process(
                target=_worker_process_entry,
                args=(worker_id, poll_interval)
            )
            process.start()
            self.workers[worker_id] = process
            print(f"Started {worker_id} (PID: {process.pid})")
    
    def stop_workers(self):
        """Stop all worker processes gracefully."""
        if not self.workers:
            print("No workers running")
            return
        
        print(f"Stopping {len(self.workers)} worker(s)...")
        
        # Send SIGTERM to all workers
        for worker_id, process in self.workers.items():
            if process.is_alive():
                process.terminate()
                print(f"Sent termination signal to {worker_id}")
        
        # Wait for graceful shutdown
        for worker_id, process in self.workers.items():
            process.join(timeout=5)
            if process.is_alive():
                print(f"Force killing {worker_id}")
                process.kill()
                process.join()
        
        self.workers.clear()
        print("All workers stopped")
    
    def get_active_workers(self) -> int:
        """Get count of active workers."""
        # Clean up dead processes
        self.workers = {
            wid: proc for wid, proc in self.workers.items()
            if proc.is_alive()
        }
        return len(self.workers)
