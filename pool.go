package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

// poolSlurm keeps one reusable compute allocation per concurrent runner.
// Slot one retains the original job name and request directory.
type poolSlurm struct {
	cfg    config
	logger *slog.Logger
	mu     sync.Mutex
}

func (p *poolSlurm) slotCount() int { return max(1, p.cfg.MaxRunners) }

func (p *poolSlurm) dir(slot int) string {
	return filepath.Join(p.cfg.StateDir, "pool"+poolSlotSuffix(slot))
}

func (p *poolSlurm) jobName(slot int) string {
	return "ghpool-" + strings.TrimSuffix(slurmJobPrefix(p.cfg.ScaleSetName), "-") + poolSlotSuffix(slot)
}

func poolSlotSuffix(slot int) string {
	if slot == 0 {
		return ""
	}
	return "-slot-" + strconv.Itoa(slot+1)
}

func (p *poolSlurm) allocations(ctx context.Context) ([]int, error) {
	out, err := exec.CommandContext(ctx, "squeue", "-h", "-u", currentUser(), "-o", "%A|%j").Output()
	if err != nil {
		return nil, fmt.Errorf("list Slurm pool allocations: %w", err)
	}
	ids := make([]int, p.slotCount())
	slots := make(map[string]int, len(ids))
	for slot := range ids {
		slots[p.jobName(slot)] = slot
	}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		fields := strings.SplitN(line, "|", 2)
		if len(fields) != 2 {
			continue
		}
		if strings.HasPrefix(fields[1], slurmJobPrefix(p.cfg.ScaleSetName)) {
			return nil, errors.New("legacy one-shot Slurm runner still allocated; drain before enabling the pool")
		}
		slot, found := slots[fields[1]]
		if !found {
			continue
		}
		id, err := strconv.Atoi(fields[0])
		if err != nil || id <= 0 {
			return nil, fmt.Errorf("invalid Slurm allocation ID %q", fields[0])
		}
		if ids[slot] != 0 {
			return nil, fmt.Errorf("multiple allocations for Slurm pool %s", fields[1])
		}
		ids[slot] = id
	}
	return ids, nil
}

func (p *poolSlurm) Ensure(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	ids, err := p.allocations(ctx)
	if err != nil {
		return err
	}
	for slot, id := range ids {
		if id == 0 {
			if _, err := p.startSlot(ctx, slot); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *poolSlurm) slotResources(slot int) (int, string, error) {
	data, err := os.ReadFile(filepath.Join(p.dir(slot), "resources.json"))
	if os.IsNotExist(err) {
		return p.cfg.CPUs, p.cfg.Memory, nil
	}
	if err != nil {
		return 0, "", fmt.Errorf("read pool slot %d resources: %w", slot+1, err)
	}
	var resources struct {
		CPUs      int `json:"cpus"`
		MemoryGiB int `json:"memory_gib"`
	}
	if err := json.Unmarshal(data, &resources); err != nil {
		return 0, "", fmt.Errorf("decode pool slot %d resources: %w", slot+1, err)
	}
	maxMemory, err := strconv.Atoi(strings.TrimSuffix(p.cfg.Memory, "G"))
	if err != nil || resources.CPUs < 1 || resources.CPUs > p.cfg.CPUs ||
		resources.MemoryGiB < 1 || resources.MemoryGiB > maxMemory {
		return 0, "", fmt.Errorf("pool slot %d resources must be positive and within %d CPUs and %s memory", slot+1, p.cfg.CPUs, p.cfg.Memory)
	}
	return resources.CPUs, strconv.Itoa(resources.MemoryGiB) + "G", nil
}

func (p *poolSlurm) startSlot(ctx context.Context, slot int) (int, error) {
	cpus, memory, err := p.slotResources(slot)
	if err != nil {
		return 0, err
	}
	if err := os.MkdirAll(filepath.Join(p.dir(slot), "requests"), 0o700); err != nil {
		return 0, err
	}
	logDir := filepath.Join(p.cfg.StateDir, "slurm")
	if err := os.MkdirAll(logDir, 0o700); err != nil {
		return 0, err
	}
	args := []string{
		"--parsable", "--job-name=" + p.jobName(slot),
		"--partition=" + p.cfg.Partition, "--nodes=1", "--ntasks=1",
		fmt.Sprintf("--cpus-per-task=%d", cpus),
		"--mem=" + memory, "--time=" + p.cfg.PoolTimeLimit,
		"--output=" + filepath.Join(logDir, "%j.out"),
		"--error=" + filepath.Join(logDir, "%j.err"),
		"--export=NONE", p.cfg.PoolScript,
		"--pool-dir", p.dir(slot), "--runner-script", p.cfg.RunnerScript,
		"--idle-seconds", strconv.Itoa(p.cfg.PoolIdleHours * 3600),
		"--runner-archive", p.cfg.RunnerArchive, "--state-dir", p.cfg.StateDir,
	}
	out, err := exec.CommandContext(ctx, "sbatch", args...).Output()
	if err != nil {
		return 0, fmt.Errorf("submit pool allocation: %w", err)
	}
	value := strings.TrimSpace(string(out))
	if before, _, ok := strings.Cut(value, ";"); ok {
		value = before
	}
	id, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("parse pool allocation ID: %w", err)
	}
	p.logger.Info("pool allocation submitted", "slurmJobID", id, "partition", p.cfg.Partition, "cpus", cpus, "memory", memory)
	return id, nil
}

func (p *poolSlurm) Submit(ctx context.Context, name, jitFile string) (int, error) {
	if !strings.HasPrefix(name, "c2ln1-") || strings.ContainsAny(name, "/\\.") {
		return 0, fmt.Errorf("invalid runner name %q", name)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if filepath.Clean(jitFile) != filepath.Join(p.cfg.StateDir, "jit", name+".jit") {
		return 0, errors.New("runner JIT configuration has an unexpected path")
	}
	ids, err := p.allocations(ctx)
	if err != nil {
		return 0, err
	}
	slot := -1
	for candidate, id := range ids {
		active, err := p.slotRequests(candidate, id)
		if err != nil {
			return 0, err
		}
		if len(active) > 0 {
			continue
		}
		if slot < 0 || id != 0 {
			slot = candidate
		}
		if id != 0 {
			break
		}
	}
	if slot < 0 {
		return 0, errors.New("all Slurm pool slots are occupied")
	}
	id := ids[slot]
	if id == 0 {
		id, err = p.startSlot(ctx, slot)
		if err != nil {
			return 0, err
		}
	}
	request := filepath.Join(p.dir(slot), "requests", name+".req")
	f, err := os.OpenFile(request, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return 0, fmt.Errorf("queue runner in pool: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(request)
		return 0, err
	}
	p.logger.Info("queued ephemeral runner within pool", "runner", name, "slurmJobID", id)
	return id, nil
}

func (p *poolSlurm) Active(ctx context.Context) (map[string]slurmJob, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	ids, err := p.allocations(ctx)
	if err != nil {
		return nil, err
	}
	total := make(map[string]slurmJob)
	for slot, id := range ids {
		active, err := p.slotRequests(slot, id)
		if err != nil {
			return nil, err
		}
		// A queued request can survive an allocation expiring before it sees
		// the marker. Idle, empty slots are never replenished automatically.
		if id == 0 && len(active) > 0 {
			id, err = p.startSlot(ctx, slot)
			if err != nil {
				return nil, err
			}
		}
		for name := range active {
			total[name] = slurmJob{ID: id, RunnerName: name}
		}
	}
	return total, nil
}

func (p *poolSlurm) slotRequests(slot, id int) (map[string]slurmJob, error) {
	directory := filepath.Join(p.dir(slot), "requests")
	entries, err := os.ReadDir(directory)
	if os.IsNotExist(err) {
		return map[string]slurmJob{}, nil
	}
	if err != nil {
		return nil, err
	}
	active := make(map[string]slurmJob)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		var suffix string
		switch {
		case strings.HasSuffix(name, ".req"):
			suffix = ".req"
		case strings.HasSuffix(name, ".running"):
			if id == 0 {
				// A JIT runner interrupted by Slurm cannot be resumed.
				if err := os.Remove(filepath.Join(directory, name)); err != nil && !os.IsNotExist(err) {
					return nil, err
				}
				continue
			}
			suffix = ".running"
		default:
			continue
		}
		name = strings.TrimSuffix(name, suffix)
		if strings.HasPrefix(name, "c2ln1-") {
			active[name] = slurmJob{ID: id, RunnerName: name}
		}
	}
	return active, nil
}

// Cancelling an individual GitHub runner must never cancel the shared pool.
// Newly submitted runners are busy until they exit, so this is defensive.
func (p *poolSlurm) Cancel(context.Context, int) error {
	return errors.New("cannot cancel a shared Slurm pool allocation via runner scale-down")
}

var _ slurmClient = (*poolSlurm)(nil)
