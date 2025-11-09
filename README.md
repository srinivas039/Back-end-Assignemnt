# QueueCTL - CLI-based Background Job Queue System

A production-grade CLI-based background job queue system built with Python. QueueCTL manages background jobs with worker processes, automatic retries using exponential backoff, and a Dead Letter Queue (DLQ) for permanently failed jobs.

## 🎯 Features

- ✅ **Job Management**: Enqueue, list, and track jobs through their lifecycle
- ✅ **Worker Processes**: Run multiple workers in parallel to process jobs concurrently
- ✅ **Automatic Retries**: Failed jobs retry automatically with exponential backoff
- ✅ **Dead Letter Queue**: Permanently failed jobs are moved to DLQ after exhausting retries
- ✅ **Persistent Storage**: SQLite database ensures jobs survive restarts
- ✅ **Job Locking**: Prevents duplicate processing with database-level locking
- ✅ **Graceful Shutdown**: Workers finish current jobs before stopping
- ✅ **Configuration Management**: Configurable retry count, backoff base, and poll interval
- ✅ **Clean CLI Interface**: Intuitive commands with helpful error messages

## 📋 Requirements

- Python 3.7 or higher
- pip (Python package manager)

## 🚀 Setup Instructions

### 1. Install Dependencies

```bash
pip install -r requirements.txt
```

### 2. Make CLI Executable (Optional)

On Unix/Linux/Mac:
```bash
chmod +x main.py
```

On Windows, you can use:
```bash
python main.py
```

### 3. Verify Installation

```bash
python main.py --version
```

## 💻 Usage Examples

### Enqueue a Job

**On Linux/Mac:**
```bash
# Basic job
python main.py enqueue '{"id":"job1","command":"echo Hello World"}'

# Job with custom retry count
python main.py enqueue '{"id":"job2","command":"sleep 2","max_retries":5}'

# Complex command
python main.py enqueue '{"id":"job3","command":"python -c \"print(42)\""}'
```

**On Windows (PowerShell):**
```powershell
# Using file (recommended)
python main.py enqueue --file job.json

# Or using escaped quotes
python main.py enqueue "{\"id\":\"job1\",\"command\":\"echo Hello World\"}"

# Or using stdin
echo '{"id":"job1","command":"echo Hello World"}' | python main.py enqueue
```

**Create a job.json file:**
```json
{"id":"job1","command":"echo Hello World"}
```
Then: `python main.py enqueue --file job.json`

### Start Workers

```bash
# Start a single worker
python main.py worker start

# Start multiple workers
python main.py worker start --count 3
```

### Stop Workers

```bash
python main.py worker stop
```

### Check Status

```bash
# View job statistics and active workers
python main.py status
```

### List Jobs

```bash
# List all jobs
python main.py list

# List jobs by state
python main.py list --state pending
python main.py list --state completed
python main.py list --state failed
python main.py list --state dead
```

### Dead Letter Queue

```bash
# List all jobs in DLQ
python main.py dlq list

# Retry a job from DLQ
python main.py dlq retry job1
```

### Configuration

```bash
# Set configuration values
python main.py config set max-retries 5
python main.py config set backoff-base 3
python main.py config set poll-interval 2

# Get a configuration value
python main.py config get max-retries

# View all configuration
python main.py config get
```

## 🏗️ Architecture Overview

### Job Lifecycle

```
pending → processing → completed
   ↓
failed → (retry with backoff) → pending
   ↓
dead (DLQ)
```

**States:**
- **pending**: Waiting to be picked up by a worker
- **processing**: Currently being executed by a worker
- **completed**: Successfully executed
- **failed**: Failed, but retryable (will retry with exponential backoff)
- **dead**: Permanently failed (moved to DLQ after max retries)

### Components

1. **Storage Layer** (`storage.py`): SQLite-based persistent storage
   - Job CRUD operations
   - Job locking mechanism
   - Configuration management

2. **Job Manager** (`job_manager.py`): Handles job execution and lifecycle
   - Job enqueueing
   - Command execution
   - Retry logic with exponential backoff
   - State transitions

3. **Worker** (`worker.py`): Worker processes that execute jobs
   - Polls for available jobs
   - Executes commands
   - Handles graceful shutdown

4. **CLI Interface** (`main.py`): Command-line interface
   - Uses Click framework for command parsing
   - Provides all required commands

### Data Persistence

Jobs are stored in a SQLite database (`storage.db`) with the following schema:

- **jobs table**: Stores all job data including state, attempts, timestamps, and locking information
- **config table**: Stores configuration values (max_retries, backoff_base, poll_interval)

### Retry Mechanism

Failed jobs are retried with exponential backoff:

```
delay = base ^ attempts seconds
```

For example, with `backoff_base = 2`:
- Attempt 1: 2 seconds delay
- Attempt 2: 4 seconds delay
- Attempt 3: 8 seconds delay

After `max_retries` attempts, the job is moved to the Dead Letter Queue.

### Concurrency & Locking

- Multiple workers can run simultaneously
- Database-level locking prevents duplicate job processing
- Jobs are locked when picked up by a worker and unlocked after completion/failure

## 🧪 Testing Instructions

### Test Script

Run the comprehensive test script:

```bash
python test_runner.py
```

This script validates:
1. ✅ Basic job completion
2. ✅ Failed job retries with backoff
3. ✅ Multiple workers processing jobs without overlap
4. ✅ Invalid commands fail gracefully
5. ✅ Job data persists after restart
6. ✅ DLQ functionality

### Manual Testing Scenarios

#### 1. Basic Job Completion

```bash
# Enqueue a simple job
python main.py enqueue '{"id":"test1","command":"echo success"}'

# Start a worker
python main.py worker start

# Wait a few seconds, then check status
python main.py status

# List completed jobs
python main.py list --state completed
```

#### 2. Failed Job Retries

```bash
# Enqueue a job that will fail
python main.py enqueue '{"id":"test2","command":"nonexistent-command","max_retries":3}'

# Start a worker
python main.py worker start

# Monitor the job - it should retry with backoff
python main.py list --state failed

# After max retries, check DLQ
python main.py dlq list
```

#### 3. Multiple Workers

```bash
# Enqueue multiple jobs
for i in {1..10}; do
  python main.py enqueue "{\"id\":\"job$i\",\"command\":\"sleep 1\"}"
done

# Start 3 workers
python main.py worker start --count 3

# Monitor status
python main.py status
```

#### 4. Job Persistence

```bash
# Enqueue some jobs
python main.py enqueue '{"id":"persist1","command":"echo test"}'
python main.py enqueue '{"id":"persist2","command":"sleep 1"}'

# Stop workers
python main.py worker stop

# Restart workers - jobs should still be there
python main.py worker start
python main.py status
```

## 📊 Assumptions & Trade-offs

### Assumptions

1. **Command Execution**: Commands are executed in a shell environment
2. **Timeout**: Jobs have a 5-minute execution timeout
3. **Storage**: SQLite is sufficient for single-machine deployment
4. **Worker Processes**: Workers run as separate processes (not threads) for true parallelism

### Trade-offs

1. **SQLite vs. PostgreSQL/MySQL**: SQLite chosen for simplicity and zero-configuration. Suitable for single-machine deployments. For distributed systems, a more robust database would be needed.

2. **Process-based Workers**: Using multiprocessing instead of threading ensures true parallelism and isolation, but uses more memory.

3. **File-based Locking**: Using database-level locking is simpler than file-based locks but requires SQLite to handle concurrent access properly.

4. **No Job Priority**: Jobs are processed FIFO. Priority queues could be added as a bonus feature.

5. **No Job Timeout Configuration**: Job timeout is hardcoded to 5 minutes. Could be made configurable.

## 🔧 Configuration

Default configuration values:

- `max_retries`: 3
- `backoff_base`: 2
- `poll_interval`: 1 (seconds)

These can be changed using the `config` command.

## 📁 Project Structure

```
QueueCTL_Full_Project/
├── main.py              # CLI entry point
├── storage.py            # SQLite storage layer
├── job_manager.py        # Job lifecycle management
├── worker.py             # Worker processes
├── utils.py              # Utility functions
├── test_runner.py        # Comprehensive test script
├── requirements.txt      # Python dependencies
├── config.json           # Legacy config (not used, using DB)
├── storage.db            # SQLite database (created automatically)
└── README.md             # This file
```

## 🐛 Troubleshooting

### Workers Not Processing Jobs

- Check if workers are running: `python main.py status`
- Verify jobs are in pending state: `python main.py list --state pending`
- Check for locked jobs that might be stuck: Jobs in "processing" state for too long

### Jobs Stuck in Processing

If a worker crashes, jobs may remain locked. You can manually unlock them by modifying the database or restarting the system (locks are cleared on worker restart).

### Database Locked

SQLite may lock if too many concurrent connections. Ensure workers are properly closed and not creating too many connections.

## 🚀 Future Enhancements (Bonus Features)

Potential improvements:

- [ ] Job timeout configuration
- [ ] Job priority queues
- [ ] Scheduled/delayed jobs (run_at)
- [ ] Job output logging
- [ ] Metrics and execution statistics
- [ ] Minimal web dashboard for monitoring
- [ ] Job dependencies
- [ ] Job cancellation

## 📝 License

This project is part of a backend developer internship assignment.

## 👤 Author

QueueCTL - CLI Job Queue System

---

**Note**: This is a production-grade implementation that handles all required features including retry logic, DLQ, persistence, worker management, and comprehensive CLI interface.
