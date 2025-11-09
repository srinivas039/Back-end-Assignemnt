"""
Persistent storage layer for QueueCTL using SQLite.
"""
import sqlite3
import json
from datetime import datetime
from typing import Optional, List, Dict
from contextlib import contextmanager


class Storage:
    """SQLite-based persistent storage for jobs."""
    
    def __init__(self, db_path: str = "storage.db"):
        self.db_path = db_path
        self._init_db()
    
    def _init_db(self):
        """Initialize database schema."""
        with self._get_connection() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS jobs (
                    id TEXT PRIMARY KEY,
                    command TEXT NOT NULL,
                    state TEXT NOT NULL,
                    attempts INTEGER DEFAULT 0,
                    max_retries INTEGER DEFAULT 3,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    locked_by TEXT,
                    locked_at TEXT,
                    next_retry_at TEXT,
                    error_message TEXT
                )
            """)
            
            conn.execute("""
                CREATE TABLE IF NOT EXISTS config (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                )
            """)
            
            # Initialize default config if not exists
            conn.execute("""
                INSERT OR IGNORE INTO config (key, value) VALUES
                ('max_retries', '3'),
                ('backoff_base', '2'),
                ('poll_interval', '1')
            """)
            
            conn.commit()
    
    @contextmanager
    def _get_connection(self):
        """Get database connection with proper cleanup."""
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
        finally:
            conn.close()
    
    def create_job(self, job_id: str, command: str, max_retries: int = 3) -> Dict:
        """Create a new job."""
        now = datetime.utcnow().isoformat() + "Z"
        job = {
            "id": job_id,
            "command": command,
            "state": "pending",
            "attempts": 0,
            "max_retries": max_retries,
            "created_at": now,
            "updated_at": now,
            "locked_by": None,
            "locked_at": None,
            "next_retry_at": None,
            "error_message": None
        }
        
        with self._get_connection() as conn:
            conn.execute("""
                INSERT INTO jobs (id, command, state, attempts, max_retries, 
                                created_at, updated_at, locked_by, locked_at, 
                                next_retry_at, error_message)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                job["id"], job["command"], job["state"], job["attempts"],
                job["max_retries"], job["created_at"], job["updated_at"],
                job["locked_by"], job["locked_at"], job["next_retry_at"],
                job["error_message"]
            ))
            conn.commit()
        
        return job
    
    def get_job(self, job_id: str) -> Optional[Dict]:
        """Get a job by ID."""
        with self._get_connection() as conn:
            row = conn.execute(
                "SELECT * FROM jobs WHERE id = ?", (job_id,)
            ).fetchone()
            
            if row:
                return dict(row)
            return None
    
    def update_job(self, job_id: str, **updates) -> bool:
        """Update job fields."""
        updates["updated_at"] = datetime.utcnow().isoformat() + "Z"
        
        set_clause = ", ".join([f"{k} = ?" for k in updates.keys()])
        values = list(updates.values()) + [job_id]
        
        with self._get_connection() as conn:
            cursor = conn.execute(
                f"UPDATE jobs SET {set_clause} WHERE id = ?",
                values
            )
            conn.commit()
            return cursor.rowcount > 0
    
    def lock_job(self, job_id: str, worker_id: str) -> bool:
        """Lock a job for processing by a worker."""
        now = datetime.utcnow().isoformat() + "Z"
        with self._get_connection() as conn:
            # Try to lock job if it's pending or failed and not already locked
            cursor = conn.execute("""
                UPDATE jobs 
                SET locked_by = ?, locked_at = ?, state = 'processing'
                WHERE id = ? 
                AND state IN ('pending', 'failed')
                AND (locked_by IS NULL OR locked_at IS NULL)
            """, (worker_id, now, job_id))
            conn.commit()
            return cursor.rowcount > 0
    
    def unlock_job(self, job_id: str):
        """Unlock a job."""
        with self._get_connection() as conn:
            conn.execute("""
                UPDATE jobs 
                SET locked_by = NULL, locked_at = NULL
                WHERE id = ?
            """, (job_id,))
            conn.commit()
    
    def get_next_pending_job(self) -> Optional[Dict]:
        """Get next pending or retryable failed job."""
        now = datetime.utcnow().isoformat() + "Z"
        with self._get_connection() as conn:
            row = conn.execute("""
                SELECT * FROM jobs 
                WHERE state IN ('pending', 'failed')
                AND (next_retry_at IS NULL OR next_retry_at <= ?)
                AND (locked_by IS NULL OR locked_at IS NULL)
                ORDER BY created_at ASC
                LIMIT 1
            """, (now,)).fetchone()
            
            if row:
                return dict(row)
            return None
    
    def list_jobs(self, state: Optional[str] = None) -> List[Dict]:
        """List jobs, optionally filtered by state."""
        with self._get_connection() as conn:
            if state:
                rows = conn.execute(
                    "SELECT * FROM jobs WHERE state = ? ORDER BY created_at DESC",
                    (state,)
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM jobs ORDER BY created_at DESC"
                ).fetchall()
            
            return [dict(row) for row in rows]
    
    def get_stats(self) -> Dict:
        """Get statistics about jobs."""
        with self._get_connection() as conn:
            stats = {}
            for state in ['pending', 'processing', 'completed', 'failed', 'dead']:
                count = conn.execute(
                    "SELECT COUNT(*) FROM jobs WHERE state = ?",
                    (state,)
                ).fetchone()[0]
                stats[state] = count
            return stats
    
    def get_config(self, key: str, default: str = None) -> Optional[str]:
        """Get configuration value."""
        with self._get_connection() as conn:
            row = conn.execute(
                "SELECT value FROM config WHERE key = ?", (key,)
            ).fetchone()
            return row[0] if row else default
    
    def set_config(self, key: str, value: str):
        """Set configuration value."""
        with self._get_connection() as conn:
            conn.execute("""
                INSERT OR REPLACE INTO config (key, value) VALUES (?, ?)
            """, (key, value))
            conn.commit()
    
    def get_all_config(self) -> Dict[str, str]:
        """Get all configuration values."""
        with self._get_connection() as conn:
            rows = conn.execute("SELECT key, value FROM config").fetchall()
            return {row[0]: row[1] for row in rows}

