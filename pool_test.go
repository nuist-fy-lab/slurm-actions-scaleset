package main

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPoolReusesOneSlurmAllocationForMultipleRunners(t *testing.T) {
	tmp := t.TempDir()
	bin := filepath.Join(tmp, "bin")
	if err := os.Mkdir(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(tmp, "slurm-state")
	calls := filepath.Join(tmp, "sbatch-calls")
	t.Setenv("SQUEUE_STATE", state)
	t.Setenv("SBATCH_CALLS", calls)
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	for name, script := range map[string]string{
		"squeue": "#!/bin/sh\nif test -f \"$SQUEUE_STATE\"; then cat \"$SQUEUE_STATE\"; fi\n",
		"sbatch": "#!/bin/sh\nprintf 'call\\n' >> \"$SBATCH_CALLS\"\nprintf '123|ghpool-ghss-c2ln1-org-c2ln1\\n' > \"$SQUEUE_STATE\"\nprintf '123\\n'\n",
	} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte(script), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	cfg := config{StateDir: filepath.Join(tmp, "state"), ScaleSetName: "c2ln1-org-c2ln1", Partition: "p1shr", CPUs: 4, Memory: "16G", PoolIdleHours: 72, PoolTimeLimit: "UNLIMITED", PoolScript: "/bin/false", RunnerScript: "/bin/true", RunnerArchive: "/tmp/archive"}
	p := &poolSlurm{cfg: cfg, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ctx := context.Background()
	if active, err := p.Active(ctx); err != nil || len(active) != 0 {
		t.Fatalf("no CI request must not allocate a warm Slurm slot: %v, %v", active, err)
	}
	if _, err := os.Stat(calls); !os.IsNotExist(err) {
		t.Fatalf("idle controller unexpectedly submitted Slurm job: %v", err)
	}
	if err := p.Ensure(ctx); err != nil {
		t.Fatal(err)
	}
	if err := p.Ensure(ctx); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"c2ln1-aabbccdd", "c2ln1-12345678"} {
		jitFile := filepath.Join(cfg.StateDir, "jit", name+".jit")
		if jobID, err := p.Submit(ctx, name, jitFile); err != nil || jobID != 123 {
			t.Fatalf("submit %s: id=%d err=%v", name, jobID, err)
		}
		active, err := p.Active(ctx)
		if err != nil || len(active) != 1 || active[name].ID != 123 {
			t.Fatalf("unexpected active runner: %v, %v", active, err)
		}
		request := filepath.Join(p.dir(0), "requests", name+".req")
		running := strings.TrimSuffix(request, ".req") + ".running"
		if err := os.Rename(request, running); err != nil {
			t.Fatal(err)
		}
		if active, err := p.Active(ctx); err != nil || len(active) != 1 {
			t.Fatalf("running runner disappeared: %v %v", active, err)
		}
		if err := os.Remove(running); err != nil {
			t.Fatal(err)
		}
		if active, err := p.Active(ctx); err != nil || len(active) != 0 {
			t.Fatalf("completed runner retained capacity: %v %v", active, err)
		}
	}
	data, err := os.ReadFile(calls)
	if err != nil || strings.Count(string(data), "call") != 1 {
		t.Fatalf("expected exactly one sbatch allocation: %q %v", data, err)
	}
	if err := p.Cancel(ctx, 123); err == nil {
		t.Fatal("runner cancellation must never cancel a shared Slurm allocation")
	}
	if err := os.Remove(state); err != nil {
		t.Fatal(err)
	}
	if active, err := p.Active(ctx); err != nil || len(active) != 0 {
		t.Fatalf("expired pool must remain released without CI: %v %v", active, err)
	}
	data, err = os.ReadFile(calls)
	if err != nil || strings.Count(string(data), "call") != 1 {
		t.Fatalf("idle pool was automatically resubmitted: %q %v", data, err)
	}
	if _, err := p.Submit(ctx, "c2ln1-1234abcd", filepath.Join(cfg.StateDir, "jit", "c2ln1-1234abcd.jit")); err != nil {
		t.Fatalf("new CI after expiry should allocate another pool: %v", err)
	}
	data, err = os.ReadFile(calls)
	if err != nil || strings.Count(string(data), "call") != 2 {
		t.Fatalf("new CI must cause exactly one new allocation: %q %v", data, err)
	}
	if err := os.WriteFile(state, []byte("999|ghss-c2ln1-org-c2ln1-c2ln1-oldrunner\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := p.Ensure(ctx); err == nil {
		t.Fatal("a pending legacy one-shot allocation must block the pool cutover")
	}
}

func TestPoolEnforcesAuthorizedCapacity(t *testing.T) {
	cfg := config{RegistrationURL: "https://github.com/test", ScaleSetName: "pool", MaxRunners: 1, Partition: "p1shr", CPUs: 4, Memory: "16G", TimeLimit: "00:30:00", RunnerScript: "runner", PoolScript: "pool", PoolIdleHours: 72, PoolTimeLimit: "UNLIMITED", RunnerArchive: "runner.tar.gz", PoolMode: true}
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	cfg.Memory = "8G"
	if err := cfg.validate(); err != nil {
		t.Fatalf("transitional 8G allocation should remain supported: %v", err)
	}
	cfg.Memory = "32G"
	if err := cfg.validate(); err == nil {
		t.Fatal("pool accepted an unauthorized memory allocation")
	}
	cfg.Memory = "16G"
	cfg.Partition = "debug"
	if err := cfg.validate(); err == nil {
		t.Fatal("unauthorized partition was accepted")
	}
	cfg.Partition = "p1shr"
	cfg.MaxRunners = 3
	if err := cfg.validate(); err != nil {
		t.Fatalf("pool should allow three independent slots: %v", err)
	}
}

func TestPoolSlotResourcesOnSubmission(t *testing.T) {
	dir := t.TempDir()
	calls := filepath.Join(dir, "calls")
	t.Setenv("SBATCH_CALLS", calls)
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	batch := "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$SBATCH_CALLS\"\nprintf '123\\n'\n"
	if err := os.WriteFile(filepath.Join(dir, "sbatch"), []byte(batch), 0o700); err != nil {
		t.Fatal(err)
	}
	pool := &poolSlurm{
		cfg: config{StateDir: filepath.Join(dir, "state"), ScaleSetName: "test",
			Partition: "p1shr", CPUs: 4, Memory: "16G", PoolTimeLimit: "UNLIMITED"},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	for _, slot := range []int{1, 2} {
		if err := os.MkdirAll(pool.dir(slot), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(pool.dir(slot), "resources.json"),
			[]byte(`{"cpus":2,"memory_gib":8}`), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for slot := range 3 {
		if _, err := pool.startSlot(context.Background(), slot); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(pool.dir(2), "resources.json"),
		[]byte(`{"cpus":5,"memory_gib":8}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.startSlot(context.Background(), 2); err == nil {
		t.Fatal("invalid slot override reached Slurm")
	}
	raw, err := os.ReadFile(calls)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	want := []string{"--cpus-per-task=4 --mem=16G", "--cpus-per-task=2 --mem=8G", "--cpus-per-task=2 --mem=8G"}
	if len(lines) != len(want) {
		t.Fatalf("unexpected sbatch calls: %q", lines)
	}
	for slot, size := range want {
		if !strings.Contains(lines[slot], size) || !strings.Contains(lines[slot], "--job-name="+pool.jobName(slot)+" ") {
			t.Errorf("slot %d submitted %q; want %s", slot+1, lines[slot], size)
		}
	}
}

func TestPoolDispatchesAcrossIndependentAllocations(t *testing.T) {
	tmp := t.TempDir()
	bin := filepath.Join(tmp, "bin")
	if err := os.Mkdir(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	slurm := filepath.Join(tmp, "slurm")
	t.Setenv("SQUEUE_STATE", slurm)
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	for name, script := range map[string]string{
		"squeue": "#!/bin/sh\ncat \"$SQUEUE_STATE\"\n",
		"sbatch": `#!/bin/sh
id=$(($(wc -l < "$SQUEUE_STATE") + 101))
for arg in "$@"; do
  case "$arg" in --job-name=*) job=${arg#*=} ;; esac
done
printf '%s|%s\n' "$id" "$job" >> "$SQUEUE_STATE"
printf '%s\n' "$id"`,
	} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte(script), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	setSlurm := func(jobs string) {
		t.Helper()
		if err := os.WriteFile(slurm, []byte(jobs), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	setSlurm("100|ghpool-ghss-c2ln1-org\n")
	cfg := config{MaxRunners: 3, StateDir: filepath.Join(tmp, "state"), ScaleSetName: "c2ln1-org",
		Partition: "p1shr", CPUs: 4, Memory: "16G", PoolIdleHours: 72, PoolTimeLimit: "UNLIMITED"}
	p := &poolSlurm{cfg: cfg, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ctx := context.Background()
	submit := func(runner string) (int, error) {
		return p.Submit(ctx, runner, filepath.Join(cfg.StateDir, "jit", runner+".jit"))
	}
	// The original slot is already running, so it needs its existing inbox.
	if err := os.MkdirAll(filepath.Join(p.dir(0), "requests"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, runner := range []struct {
		name string
		id   int
	}{
		{"c2ln1-00000001", 100},
		{"c2ln1-00000002", 102},
		{"c2ln1-00000003", 103},
	} {
		if id, err := submit(runner.name); id != runner.id || err != nil {
			t.Fatalf("runner %s went to %d, want %d: %v", runner.name, id, runner.id, err)
		}
	}
	if _, err := submit("c2ln1-00000004"); err == nil {
		t.Fatal("a fourth runner exceeded the configured pool capacity")
	}
	if active, err := p.Active(ctx); len(active) != 3 || err != nil {
		t.Fatalf("active slots after controller recovery: %v (%v)", active, err)
	}
	request := filepath.Join(p.dir(1), "requests", "c2ln1-00000002.req")
	if err := os.Remove(request); err != nil {
		t.Fatal(err)
	}
	if id, err := submit("c2ln1-00000004"); id != 102 || err != nil {
		t.Fatalf("idle slot was not reused: %d (%v)", id, err)
	}
	request = filepath.Join(p.dir(1), "requests", "c2ln1-00000004.req")
	if err := os.Remove(request); err != nil {
		t.Fatal(err)
	}
	setSlurm("100|ghpool-ghss-c2ln1-org\n103|ghpool-ghss-c2ln1-org-slot-3\n")
	if active, err := p.Active(ctx); len(active) != 2 || err != nil {
		t.Fatalf("expired idle slot should stay released: %v (%v)", active, err)
	}
}
