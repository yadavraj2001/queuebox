# QueueBox

Small background tasks shouldn't disappear when a local worker restarts. QueueBox is a single-host task queue for lightweight developer batch work. It runs a fixed set of local handlers, stores jobs durably, and shows pending, running, completed, and failed work without a separate server.

## Try it locally

Python 3.10+ and the standard library are sufficient.

```sh
python queuebox.py enqueue word-count "Durable jobs survive a restart"
python queuebox.py enqueue sha256 "sample content"
python queuebox.py worker --once # repeat to run the second job, or omit --once for continuous work
python queuebox.py status
python -m unittest -v
```

The JSON status view shows state counts, expired leases, attempts, results, and errors, without job payloads or lease tokens. Use `--db /path/to/queue.sqlite` before the subcommand or set `QUEUEBOX_DB` to change the database location.

### Captured CLI demo

![QueueBox terminal output showing a completed word-count job](docs/cli-status.svg)

## Docker

```sh
docker build -t queuebox .
docker volume create queuebox-data
docker run --rm -v queuebox-data:/data queuebox enqueue word-count "Reliable background work"
docker run --rm -v queuebox-data:/data queuebox worker --once
docker run --rm -v queuebox-data:/data queuebox status
```

The image is configured to run as a non-root user. On bind mounts, ensure UID 10001 can write the directory. Use a local filesystem; do not share the SQLite database across machines or network filesystems.

## Design decisions

```text
             (temporary failure or expired lease)
                      +--- backoff ---+
                      |               |
enqueue -> queued -> leased/running --+--> succeeded
                          |
                          +--> dead (attempt limit reached)
```

- SQLite WAL and full synchronous commits provide durable local storage. A short immediate transaction serializes selection and claiming between local workers.
- Work runs outside the database transaction. Each claim gets a random lease token; completion or failure is accepted only with the current, unexpired token.
- The next worker claim recovers expired leases. Failures retry after 1, 2, 4, … seconds, up to 60 seconds. Terminal failures remain in the database for inspection.
- Delivery can occur more than once, for example when a worker stops after doing work but before acknowledging it. Both built-in handlers are pure and safe to repeat. No subprocesses, user-supplied code, or network calls run as jobs.
- For a backup, use SQLite's backup mechanism or stop the workers and back up the complete database safely. Do not copy only the main file while a live WAL database is being written.

## Scope

This is a portfolio demonstration, not a hosted multi-tenant service or a distributed queue. It has no long-running lease renewal, job cancellation, UI, retention scheduler, authentication, or exactly-once external effects. Limit access to the database file and don't enqueue sensitive input. Built with AI assistance.
