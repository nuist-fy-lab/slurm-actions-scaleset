# slurm-actions-scaleset

**English** | [简体中文](README.zh-CN.md)

Thin Slurm adapter for the official GitHub Actions Runner Scale Set client.

## Overview

`slurm-actions-scaleset` bridges GitHub Actions Runner Scale Sets with an HPC Slurm cluster. GitHub owns workflow queueing, long polling, job acknowledgements, and just-in-time (JIT) runner registration; this controller translates desired runner capacity into ephemeral Slurm compute jobs.

The controller runs as a lightweight user-space daemon on a Slurm login node, while every CI job executes inside an isolated environment on a Slurm compute node.

```text
GitHub Actions Scale Set API
             │
             │ Long Polling & JIT Runner Config
             ▼
Login-Node Controller (slurm-actions-scaleset)
             │
             ├── One-Shot Mode ──► sbatch per CI job (ephemeral Slurm job)
             └── Pool Mode     ──► Rolling-lease Slurm allocation (.req queue)
                                         │
                                         ▼
                           Compute-Node Ephemeral JIT Runner
```

## Execution Modes

### 1. One-Shot Mode (Default)

Submits a fresh Slurm job for each incoming GitHub Actions job and releases the allocation immediately upon job completion:

- **Default Profile**: `PARTITION=p1shr`, `CPUS=4`, `MEMORY=16G`, `WALLTIME=00:30:00`, `MAX_RUNNERS=1`
- **Short Backfill Friendly**: Bounded 30-minute wall-time allows Slurm to schedule runners into short backfill windows.
- **Clean Lifecycle**: Each runner processes exactly one GitHub workflow job and exits naturally with Slurm `COMPLETED` status.

### 2. Persistent Pool Mode (Opt-In)

For frequent short CI jobs, enable `POOL_MODE='true'` with `scripts/pool-worker.sh` to avoid repeated Slurm queue wait times:

- **On-Demand Allocation**: `MAX_RUNNERS` caps the number of concurrent CI jobs. Each occupied slot uses a separate Slurm allocation with 4 CPUs and 16 GiB by default. The controller reuses idle slots before submitting more.
- **Fresh Per-Job JIT Runner**: The compute-node pool worker watches a mode-`0700` request directory and spawns a brand-new single-job GitHub JIT runner for each `.req` marker, cleaning up temporary state after every job while keeping the underlying Slurm slot warm.
- **Rolling Idle Lease (`POOL_IDLE_HOURS=72`)**: Each completed CI job renews its slot's lease. Each worker releases its own allocation after the idle interval or when approaching a finite `POOL_TIME_LIMIT` deadline with a 35-minute margin.

> **Mode Switching Note**: Always stop the controller and drain or cancel any active one-shot/pool Slurm job before toggling `POOL_MODE`.

## Configuration & Network Isolation

An optional `idle-hours` file in each slot directory overrides the pool default for new allocations. Use a whole number from 1 to 168. Slot 1 uses `$STATE_DIR/pool`. Later slots use `$STATE_DIR/pool-slot-<number>`.

An optional `resources.json` in the same slot directory sets the CPU count and memory for its next Slurm allocation. For example, `{"cpus":2,"memory_gib":8}` requests two CPUs and 8 GiB. Both values must be positive integers within the controller's configured capacity. Allocations already submitted keep their original resources.

Runtime settings are separated from operational scripts (see templates in [`config/`](config/)):

| File | Responsibility |
| :--- | :--- |
| `config/controller.conf` | Organization/repository URL, Scale Set name, Slurm partition, CPU/memory limits, and pool mode settings |
| `config/runtime.conf` | Compute-node proxy endpoints, Git/package egress routes, shared immutable toolcache, and per-job scratch paths |

### Compute-Node Egress & Bridge

Compute nodes without direct external internet access route runner traffic through a node-local loopback HTTP CONNECT-to-SOCKS5 bridge (GOST `v3.3.0`, bound to `127.0.0.1:<ephemeral-port>`) and configurable Tailscale/SOCKS transport. Only loopback addresses remain in `NO_PROXY` on compute nodes.

## Security & Runtime Hardening

- **Ephemeral Per-Job Isolation**: CI jobs never write to the shared `$HOME` directory on compute nodes. Each job receives its own temporary Git global config, Mamba root, and Conda package cache, while sharing the immutable toolchain under a shared file lock.
- **Protected Credentials**: GitHub JIT runner tokens, Git credentials, and proxy secrets are written exclusively to mode-`0600` per-job temporary files and never passed via command-line arguments (`argv`).
- **Process Resilience & Watchdog**:
  - The login-node controller runs as a user `systemd` service with `KillMode=process`, ensuring controller restarts do not terminate running Slurm jobs.
  - A 1-minute `systemd` watchdog (`scripts/watchdog.sh`) monitors controller heartbeats and enforces the single-runner Slurm concurrency cap.
- **CI Policy**: This repository's own CI runs on GitHub-hosted Ubuntu runners only on pushes to organization branches; external pull requests do not trigger self-hosted execution.

## Repository Layout

```text
main.go / scaler.go / slurm.go / pool.go / heartbeat.go   Scale-set controller & Slurm adapter
cmd/                                                      Auxiliary bridge utilities
config/
  controller.conf.example                                 Scale-set & Slurm capacity template
  runtime.conf.example                                    Compute-node runtime & proxy template
scripts/
  start-controller.sh                                     Controller launcher
  compute-runner.sh                                       One-shot Slurm job runner script
  pool-worker.sh                                          Rolling-lease Slurm pool worker
  watchdog.sh                                             Heartbeat & capacity watchdog
  update-shared-toolcache.sh                              Immutable toolchain updater
systemd/                                                  User-level systemd service & timer units
```
