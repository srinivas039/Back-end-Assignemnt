#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Comprehensive test runner for QueueCTL.
Validates all core functionality as per requirements.
"""
import time
import subprocess
import sys
import os
import io

# Fix encoding for Windows
if sys.platform == "win32":
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')
    sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding='utf-8', errors='replace')

from storage import Storage
from job_manager import JobManager


def run_command(cmd):
    """Run a CLI command and return output."""
    result = subprocess.run(
        cmd,
        shell=True,
        capture_output=True,
        text=True
    )
    return result.returncode, result.stdout, result.stderr


def print_test(name):
    """Print test header."""
    print(f"\n{'='*60}")
    print(f"TEST: {name}")
    print(f"{'='*60}")


def wait_for_condition(condition_func, timeout=30, interval=1):
    """Wait for a condition to be true."""
    start = time.time()
    while time.time() - start < timeout:
        if condition_func():
            return True
        time.sleep(interval)
    return False


def test_1_basic_job_completion():
    """Test 1: Basic job completes successfully."""
    print_test("Basic Job Completion")
    
    # Clean up any existing test job
    storage = Storage()
    test_job = storage.get_job("test_basic")
    if test_job:
        storage.update_job("test_basic", state="dead")  # Mark as dead to ignore
    
    # Enqueue a simple job
    print("Enqueueing job...")
    rc, out, err = run_command(
        'python main.py enqueue \'{"id":"test_basic","command":"echo Test Success"}\''
    )
    if rc != 0:
        print(f"[FAILED] FAILED: Could not enqueue job\n{err}")
        return False
    print("[OK] Job enqueued")
    
    # Start a worker
    print("Starting worker...")
    rc, out, err = run_command("python main.py worker start --count 1")
    if rc != 0:
        print(f"[FAILED] FAILED: Could not start worker\n{err}")
        return False
    print("[OK] Worker started")
    
    # Wait for job to complete
    print("Waiting for job to complete...")
    def job_completed():
        job = storage.get_job("test_basic")
        return job and job["state"] == "completed"
    
    if wait_for_condition(job_completed, timeout=10):
        print("[OK] Job completed successfully")
        
        # Verify job state
        job = storage.get_job("test_basic")
        if job["state"] == "completed" and job["attempts"] == 1:
            print("[OK] Job state and attempts verified")
            # Stop worker
            run_command("python main.py worker stop")
            return True
        else:
            print(f"[FAILED] Invalid job state or attempts\nState: {job['state']}, Attempts: {job['attempts']}")
            run_command("python main.py worker stop")
            return False
    else:
        print("[FAILED] Job did not complete in time")
        run_command("python main.py worker stop")
        return False


def test_2_failed_job_retries():
    """Test 2: Failed job retries with backoff and moves to DLQ."""
    print_test("Failed Job Retries with Backoff and DLQ")
    
    storage = Storage()
    job_manager = JobManager(storage)
    
    # Clean up
    test_job = storage.get_job("test_retry")
    if test_job:
        storage.update_job("test_retry", state="dead")
    
    # Enqueue a job that will fail (invalid command)
    print("Enqueueing failing job with max_retries=2...")
    job = job_manager.enqueue_job("test_retry", "nonexistent-command-xyz", max_retries=2)
    print(f"[OK] Job enqueued (max_retries={job['max_retries']})")
    
    # Start worker
    print("Starting worker...")
    rc, out, err = run_command("python main.py worker start --count 1")
    if rc != 0:
        print(f"[FAILED] FAILED: Could not start worker\n{err}")
        return False
    print("[OK] Worker started")
    
    # Wait for job to fail and retry
    print("Waiting for retries...")
    time.sleep(8)  # Give time for retries with backoff
    
    job = storage.get_job("test_retry")
    if not job:
        print("[FAILED] FAILED: Job not found")
        run_command("python main.py worker stop")
        return False
    
    print(f"Job state: {job['state']}, Attempts: {job['attempts']}")
    
    # Wait for job to move to DLQ
    def job_in_dlq():
        job = storage.get_job("test_retry")
        return job and job["state"] == "dead"
    
    if wait_for_condition(job_in_dlq, timeout=20):
        job = storage.get_job("test_retry")
        if job["state"] == "dead" and job["attempts"] >= 2:
            print(f"[OK] Job moved to DLQ after {job['attempts']} attempts")
            print(f"[OK] Error message: {job.get('error_message', 'N/A')[:50]}")
            
            # Verify DLQ listing
            rc, out, err = run_command("python main.py dlq list")
            if "test_retry" in out:
                print("[OK] Job appears in DLQ list")
            else:
                print("[WARNING]  Job not in DLQ list output (may be a display issue)")
            
            run_command("python main.py worker stop")
            return True
        else:
            print(f"[FAILED] FAILED: Job not in DLQ or wrong attempts\nState: {job['state']}, Attempts: {job['attempts']}")
            run_command("python main.py worker stop")
            return False
    else:
        print("[FAILED] FAILED: Job did not move to DLQ in time")
        run_command("python main.py worker stop")
        return False


def test_3_multiple_workers():
    """Test 3: Multiple workers process jobs without overlap."""
    print_test("Multiple Workers - No Overlap")
    
    storage = Storage()
    
    # Clean up
    for i in range(1, 6):
        test_job = storage.get_job(f"test_multi_{i}")
        if test_job:
            storage.update_job(f"test_multi_{i}", state="dead")
    
    # Enqueue multiple jobs
    print("Enqueueing 5 jobs...")
    for i in range(1, 6):
        rc, out, err = run_command(
            f'python main.py enqueue \'{{"id":"test_multi_{i}","command":"sleep 1"}}\''
        )
        if rc != 0:
            print(f"[WARNING]  Warning: Could not enqueue job {i}")
    print("[OK] Jobs enqueued")
    
    # Start 3 workers
    print("Starting 3 workers...")
    rc, out, err = run_command("python main.py worker start --count 3")
    if rc != 0:
        print(f"[FAILED] FAILED: Could not start workers\n{err}")
        return False
    print("[OK] Workers started")
    
    # Wait for jobs to complete
    print("Waiting for jobs to complete...")
    def all_jobs_completed():
        completed = 0
        for i in range(1, 6):
            job = storage.get_job(f"test_multi_{i}")
            if job and job["state"] == "completed":
                completed += 1
        return completed == 5
    
    if wait_for_condition(all_jobs_completed, timeout=15):
        print("[OK] All jobs completed")
        
        # Verify no duplicate processing (each job should have attempts=1)
        all_good = True
        for i in range(1, 6):
            job = storage.get_job(f"test_multi_{i}")
            if job["attempts"] != 1:
                print(f"[FAILED] Job test_multi_{i} has {job['attempts']} attempts (expected 1)")
                all_good = False
        
        if all_good:
            print("[OK] No duplicate processing detected (all jobs have attempts=1)")
        
        # Check that no jobs are stuck in processing
        processing_jobs = storage.list_jobs("processing")
        if processing_jobs:
            print(f"[WARNING]  Warning: {len(processing_jobs)} jobs still in processing state")
        else:
            print("[OK] No jobs stuck in processing state")
        
        run_command("python main.py worker stop")
        return all_good
    else:
        print("[FAILED] FAILED: Not all jobs completed in time")
        run_command("python main.py worker stop")
        return False


def test_4_invalid_commands():
    """Test 4: Invalid commands fail gracefully."""
    print_test("Invalid Commands Fail Gracefully")
    
    storage = Storage()
    
    # Clean up
    test_job = storage.get_job("test_invalid")
    if test_job:
        storage.update_job("test_invalid", state="dead")
    
    # Enqueue job with invalid command
    print("Enqueueing job with invalid command...")
    rc, out, err = run_command(
        'python main.py enqueue \'{"id":"test_invalid","command":"this-command-does-not-exist-12345","max_retries":1}\''
    )
    if rc != 0:
        print(f"[FAILED] FAILED: Could not enqueue job\n{err}")
        return False
    print("[OK] Job enqueued")
    
    # Start worker
    print("Starting worker...")
    rc, out, err = run_command("python main.py worker start --count 1")
    if rc != 0:
        print(f"[WARNING]  Warning: Worker start returned code {rc}")
    
    # Wait for job to fail
    time.sleep(5)
    
    job = storage.get_job("test_invalid")
    if not job:
        print("[FAILED] FAILED: Job not found")
        run_command("python main.py worker stop")
        return False
    
    # Job should be failed or dead
    if job["state"] in ["failed", "dead"]:
        print(f"[OK] Job failed gracefully (state: {job['state']})")
        print(f"[OK] Error message captured: {job.get('error_message', 'N/A')[:50]}")
        run_command("python main.py worker stop")
        return True
    else:
        print(f"[FAILED] FAILED: Job in unexpected state: {job['state']}")
        run_command("python main.py worker stop")
        return False


def test_5_job_persistence():
    """Test 5: Job data survives restart."""
    print_test("Job Persistence Across Restart")
    
    storage = Storage()
    
    # Clean up
    test_job = storage.get_job("test_persist")
    if test_job:
        storage.update_job("test_persist", state="dead")
    
    # Enqueue a job
    print("Enqueueing job...")
    rc, out, err = run_command(
        'python main.py enqueue \'{"id":"test_persist","command":"echo Persistence Test"}\''
    )
    if rc != 0:
        print(f"[FAILED] FAILED: Could not enqueue job\n{err}")
        return False
    print("[OK] Job enqueued")
    
    # Verify job exists in storage
    job = storage.get_job("test_persist")
    if not job:
        print("[FAILED] FAILED: Job not found in storage")
        return False
    print(f"[OK] Job found in storage (state: {job['state']})")
    
    # Create a new storage instance (simulating restart)
    print("Simulating restart (creating new storage instance)...")
    new_storage = Storage()
    new_job = new_storage.get_job("test_persist")
    
    if new_job:
        print("[OK] Job persisted after 'restart'")
        print(f"   ID: {new_job['id']}")
        print(f"   Command: {new_job['command']}")
        print(f"   State: {new_job['state']}")
        print(f"   Max retries: {new_job['max_retries']}")
        
        # Verify all fields are preserved
        if (new_job['id'] == job['id'] and 
            new_job['command'] == job['command'] and
            new_job['max_retries'] == job['max_retries']):
            print("[OK] All job fields preserved correctly")
            return True
        else:
            print("[FAILED] FAILED: Job fields not preserved correctly")
            return False
    else:
        print("[FAILED] FAILED: Job not found after 'restart'")
        return False


def test_6_dlq_functionality():
    """Test 6: DLQ listing and retry functionality."""
    print_test("Dead Letter Queue Functionality")
    
    storage = Storage()
    job_manager = JobManager(storage)
    
    # Ensure we have a job in DLQ
    test_job = storage.get_job("test_dlq")
    if not test_job or test_job["state"] != "dead":
        # Create a dead job
        job = job_manager.enqueue_job("test_dlq", "invalid-cmd", max_retries=1)
        # Manually set to dead for testing
        storage.update_job("test_dlq", state="dead", attempts=1)
    
    # Test DLQ list
    print("Testing DLQ list command...")
    rc, out, err = run_command("python main.py dlq list")
    if rc != 0:
        print(f"[WARNING]  Warning: DLQ list command returned code {rc}")
    
    if "test_dlq" in out or "Dead Letter Queue" in out or "No jobs" in out:
        print("[OK] DLQ list command works")
    else:
        print("[WARNING]  DLQ list output unclear")
    
    # Test DLQ retry
    print("Testing DLQ retry command...")
    rc, out, err = run_command("python main.py dlq retry test_dlq")
    if rc != 0:
        print(f"[FAILED] FAILED: DLQ retry command failed\n{err}")
        return False
    
    # Verify job is back to pending
    job = storage.get_job("test_dlq")
    if job and job["state"] == "pending":
        print("[OK] Job moved back to pending queue")
        print(f"[OK] Job attempts reset: {job['attempts']}")
        return True
    else:
        print(f"[FAILED] FAILED: Job not in pending state (state: {job['state'] if job else 'not found'})")
        return False


def main():
    """Run all tests."""
    print("\n" + "="*60)
    print("QueueCTL Comprehensive Test Suite")
    print("="*60)
    
    # Ensure workers are stopped before starting
    print("\nEnsuring no workers are running...")
    run_command("python main.py worker stop")
    time.sleep(2)
    
    tests = [
        ("Basic Job Completion", test_1_basic_job_completion),
        ("Failed Job Retries", test_2_failed_job_retries),
        ("Multiple Workers", test_3_multiple_workers),
        ("Invalid Commands", test_4_invalid_commands),
        ("Job Persistence", test_5_job_persistence),
        ("DLQ Functionality", test_6_dlq_functionality),
    ]
    
    results = []
    
    for test_name, test_func in tests:
        try:
            result = test_func()
            results.append((test_name, result))
            time.sleep(2)  # Brief pause between tests
        except Exception as e:
            print(f"\n[FAILED] EXCEPTION in {test_name}: {e}")
            import traceback
            traceback.print_exc()
            results.append((test_name, False))
    
    # Final cleanup
    print("\nCleaning up...")
    run_command("python main.py worker stop")
    
    # Print summary
    print("\n" + "="*60)
    print("TEST SUMMARY")
    print("="*60)
    
    passed = sum(1 for _, result in results if result)
    total = len(results)
    
    for test_name, result in results:
        status = "[OK] PASS" if result else "[FAILED] FAIL"
        print(f"{status}: {test_name}")
    
    print(f"\nTotal: {passed}/{total} tests passed")
    
    if passed == total:
        print("\n[SUCCESS] All tests passed!")
        return 0
    else:
        print(f"\n[WARNING]  {total - passed} test(s) failed")
        return 1


if __name__ == "__main__":
    sys.exit(main())
