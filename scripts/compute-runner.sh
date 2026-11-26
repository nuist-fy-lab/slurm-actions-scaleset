#!/usr/bin/env bash
set -euo pipefail

runner_name=''
jit_file=''
runner_archive=''
state_dir=''

while [[ $# -gt 0 ]]; do
  case "$1" in
    --runner-name) runner_name="$2"; shift 2 ;;
    --jit-file) jit_file="$2"; shift 2 ;;
    --runner-archive) runner_archive="$2"; shift 2 ;;
    --state-dir) state_dir="$2"; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

test -n "$runner_name"
test -r "$jit_file"
test -r "$runner_archive"
test -n "$state_dir"

export USER="${USER:-$(id -un)}"
home="$(getent passwd "$(id -u)" | cut -d: -f6)"
test -n "$home"
export HOME="$home"
runtime_config="${RUNNER_RUNTIME_CONFIG:-$home/.config/slurm-actions-scaleset/runtime.conf}"
test -r "$runtime_config"
. "$runtime_config"

: "${RUNNER_WORK_ROOT:?RUNNER_WORK_ROOT is required}"
: "${TOOLCHAIN_BIN:?TOOLCHAIN_BIN is required}"
: "${SHARED_TOOL_CACHE:?SHARED_TOOL_CACHE is required}"
: "${TOOLCHAIN_LOCK_FILE:?TOOLCHAIN_LOCK_FILE is required}"
: "${SHARED_GO_MODULE_CACHE:?SHARED_GO_MODULE_CACHE is required}"
: "${GOST_BIN:?GOST_BIN is required}"
: "${LOCAL_HTTP_PROXY_HOST:?LOCAL_HTTP_PROXY_HOST is required}"
: "${GIT_TARGET_URL_PREFIX:?GIT_TARGET_URL_PREFIX is required}"
: "${GIT_EGRESS_HOST:?GIT_EGRESS_HOST is required}"
: "${GIT_EGRESS_PORT:?GIT_EGRESS_PORT is required}"
: "${GIT_EGRESS_USERNAME:?GIT_EGRESS_USERNAME is required}"
: "${GIT_EGRESS_TLS_SECURE:?GIT_EGRESS_TLS_SECURE is required}"
: "${EGRESS_TOKEN_FILE:?EGRESS_TOKEN_FILE is required}"
: "${RUNNER_NO_PROXY:?RUNNER_NO_PROXY is required}"
: "${RUNNER_PROXY_LOGIN:=c2ln1.hpcoder.com}"
: "${RUNNER_SOCKS_HOST:=rs.fyzure.fyi}"
: "${RUNNER_SOCKS_PORT:=14150}"
: "${RUNNER_PROXY_CREDENTIALS:=$home/.config/proxy/credentials.sh}"

test -x "$GOST_BIN"
test -r "$EGRESS_TOKEN_FILE"
test -O "$RUNNER_PROXY_CREDENTIALS"
test "$(stat -c %a "$RUNNER_PROXY_CREDENTIALS")" = 600

toolchain="$TOOLCHAIN_BIN"
run_dir="${RUNNER_WORK_ROOT%/}/github-scale-set-${SLURM_JOB_ID}-${runner_name}"
log_dir="$state_dir/runners/${runner_name}-${SLURM_JOB_ID}"
toolchain_lock="$TOOLCHAIN_LOCK_FILE"
job_git_config="$run_dir/gitconfig"
gost_config="$run_dir/gost.json"
bridge_pid=''
tunnel_pid=''

cleanup() {
  mkdir -p "$log_dir"
  if [[ -d "$run_dir/_diag" ]]; then
    cp -a "$run_dir/_diag" "$log_dir/" 2>/dev/null || true
  fi
  if [[ -n "$bridge_pid" ]]; then
    kill "$bridge_pid" >/dev/null 2>&1 || true
    wait "$bridge_pid" 2>/dev/null || true
  fi
  if [[ -n "$tunnel_pid" ]]; then
    kill "$tunnel_pid" >/dev/null 2>&1 || true
    wait "$tunnel_pid" 2>/dev/null || true
  fi
  rm -rf "$run_dir"
}
trap cleanup EXIT INT TERM

mkdir -p "$run_dir" "$log_dir" "$(dirname "$toolchain_lock")" "$SHARED_GO_MODULE_CACHE"

# Runner jobs may share one read-only toolchain, while maintenance takes an
# exclusive lock before mutating it.
exec 8>"$toolchain_lock"
flock -s 8

tar -xzf "$runner_archive" -C "$run_dir"

# setup-* actions check the Actions tool cache before downloading. Populate
# each ephemeral job with read-only links to centrally managed cached tools.
# Versions not present here remain job-local and can still be downloaded.
tool_cache="$run_dir/_work/_tool"
shared_tool_cache="$SHARED_TOOL_CACHE"
mkdir -p "$tool_cache"
if [[ -d "$shared_tool_cache" ]]; then
  for tool_dir in "$shared_tool_cache"/*; do
    [[ -d "$tool_dir" ]] || continue
    tool_name="$(basename "$tool_dir")"
    mkdir -p "$tool_cache/$tool_name"
    for version_dir in "$tool_dir"/*; do
      [[ -d "$version_dir" ]] || continue
      # Only expose administrator-completed immutable cache entries. An
      # incomplete shared version must never become a writable target for
      # setup-* actions from multiple concurrent runners.
      if ! find "$version_dir" -maxdepth 1 -type f -name '*.complete' -print -quit | grep -q .; then
        continue
      fi
      ln -sfn "$version_dir" "$tool_cache/$tool_name/$(basename "$version_dir")"
    done
  done
fi
export RUNNER_TOOL_CACHE="$tool_cache"
export AGENT_TOOLSDIRECTORY="$tool_cache"
export GOMODCACHE="$SHARED_GO_MODULE_CACHE"

export PATH="$toolchain:$home/.local/bin:$PATH"

# Keep mutable per-job tool state off the shared home configuration so up to
# four concurrent runners cannot race on ~/.gitconfig or Mamba caches.
: >"$job_git_config"
chmod 600 "$job_git_config"
export GIT_CONFIG_GLOBAL="$job_git_config"
export MAMBA_ROOT_PREFIX="$run_dir/mamba-root"
export CONDA_PKGS_DIRS="$run_dir/conda-pkgs"

# Runners in different Slurm allocations may share a compute node. Let the
# kernel choose distinct addresses for this job's proxies and SSH tunnel.
ports=$("$toolchain/python" - "$LOCAL_HTTP_PROXY_HOST" <<'PY'
import socket
import sys

with socket.socket() as http, socket.socket() as git, socket.socket() as upstream:
    http.bind((sys.argv[1], 0))
    git.bind((sys.argv[1], 0))
    upstream.bind((sys.argv[1], 0))
    print(http.getsockname()[1], git.getsockname()[1], upstream.getsockname()[1])
PY
)
read -r LOCAL_HTTP_PROXY_PORT LOCAL_GIT_PROXY_PORT upstream_port <<<"$ports"

await_listeners() {
  "$toolchain/python" - "$@" <<'PY'
import os
from pathlib import Path
import sys
import time

label, pid = sys.argv[1], int(sys.argv[2])
ports = {int(value) for value in sys.argv[3:]}
proc = Path("/proc") / str(pid)
deadline = time.monotonic() + 30
while time.monotonic() < deadline:
    try:
        sockets = set()
        for fd in (proc / "fd").iterdir():
            try:
                target = os.readlink(fd)
            except FileNotFoundError:
                continue
            if target.startswith("socket:["):
                sockets.add(target[8:-1])
        with (proc / "net/tcp").open() as table:
            next(table)
            listening = {
                int(row[1].split(":")[1], 16)
                for row in map(str.split, table)
                if row[3] == "0A" and row[9] in sockets
            }
    except (FileNotFoundError, ProcessLookupError):
        raise SystemExit(f"the runner's {label} process exited before binding")
    if ports <= listening:
        break
    time.sleep(.05)
else:
    raise SystemExit(f"the runner's {label} process did not bind its loopback ports")
PY
}

# Git talks only to a loopback proxy. The protected git.rs credential lives in
# GOST's temporary per-job config and never enters Git argv/env/config.
printf '[http "%s"]\n\tproxy = http://%s:%s\n' \
  "$GIT_TARGET_URL_PREFIX" "$LOCAL_HTTP_PROXY_HOST" "$LOCAL_GIT_PROXY_PORT" \
  >"$job_git_config"
chmod 600 "$job_git_config"

if command -v git-lfs >/dev/null 2>&1; then
  git lfs install --skip-repo >/dev/null
fi

# Use the same route as the interactive proxy, with a separate SSH process
# for this job so its teardown cannot close another runner's SOCKS path.
ssh -nNT -oBatchMode=yes -oConnectTimeout=5 -oExitOnForwardFailure=yes \
  -oControlMaster=no -oControlPath=none -oCompression=no \
  -oServerAliveInterval=60 -oServerAliveCountMax=3 -c aes128-gcm@openssh.com \
  -L "$LOCAL_HTTP_PROXY_HOST:$upstream_port:$RUNNER_SOCKS_HOST:$RUNNER_SOCKS_PORT" \
  "$USER@$RUNNER_PROXY_LOGIN" >"$log_dir/ssh-proxy.log" 2>&1 &
tunnel_pid=$!
await_listeners SSH "$tunnel_pid" "$upstream_port"

# The authenticated SOCKS URL must not leak into child argv/environment.
unset http_proxy https_proxy all_proxy HTTP_PROXY HTTPS_PROXY ALL_PROXY ftp_proxy FTP_PROXY

# Convert the authenticated SOCKS endpoint into a loopback HTTP CONNECT
# proxy. The credential moves through a private file descriptor.
GOST_CONFIG="$gost_config" \
LOCAL_HTTP_PROXY_HOST="$LOCAL_HTTP_PROXY_HOST" \
LOCAL_HTTP_PROXY_PORT="$LOCAL_HTTP_PROXY_PORT" \
LOCAL_GIT_PROXY_PORT="$LOCAL_GIT_PROXY_PORT" \
UPSTREAM_PROXY_PORT="$upstream_port" \
GIT_EGRESS_HOST="$GIT_EGRESS_HOST" \
GIT_EGRESS_PORT="$GIT_EGRESS_PORT" \
GIT_EGRESS_USERNAME="$GIT_EGRESS_USERNAME" \
GIT_EGRESS_TLS_SECURE="$GIT_EGRESS_TLS_SECURE" \
EGRESS_TOKEN_FILE="$EGRESS_TOKEN_FILE" \
GOST_LOG_LEVEL="${GOST_LOG_LEVEL:-warn}" \
"$toolchain/python" 3< <(
  PROXY_USER=''
  PROXY_PASS=''
  . "$RUNNER_PROXY_CREDENTIALS"
  printf '%s\0%s' "$PROXY_USER" "$PROXY_PASS"
) <<'PY'
import json
import os
from pathlib import Path

with os.fdopen(3, "rb") as stream:
    user, separator, password = stream.read().decode().partition("\0")
if not separator or not user or not password:
    raise SystemExit("the runner's SOCKS credentials are incomplete")
connector = {"type": "socks5", "auth": {"username": user, "password": password}}

token = Path(os.environ["EGRESS_TOKEN_FILE"]).read_text().strip()
if not token:
    raise SystemExit("egress token is empty")
tls_secure = os.environ["GIT_EGRESS_TLS_SECURE"].lower() in {"1", "true", "yes", "on"}

def socks_node(name):
    return {
        "name": name,
        "addr": f'{os.environ["LOCAL_HTTP_PROXY_HOST"]}:{os.environ["UPSTREAM_PROXY_PORT"]}',
        "connector": connector,
        "dialer": {"type": "tcp"},
    }

config = {
    "services": [
        {
            "name": "runner-http-proxy",
            "addr": f'{os.environ["LOCAL_HTTP_PROXY_HOST"]}:{os.environ["LOCAL_HTTP_PROXY_PORT"]}',
            "handler": {"type": "http", "chain": "runner-chain"},
            "listener": {"type": "tcp"},
        },
        {
            "name": "runner-git-proxy",
            "addr": f'{os.environ["LOCAL_HTTP_PROXY_HOST"]}:{os.environ["LOCAL_GIT_PROXY_PORT"]}',
            "handler": {"type": "http", "chain": "git-chain"},
            "listener": {"type": "tcp"},
        },
    ],
    "chains": [
        {
            "name": "runner-chain",
            "hops": [{"name": "socks-hop", "nodes": [socks_node("runner-upstream")]}],
        },
        {
            "name": "git-chain",
            "hops": [
                {"name": "socks-hop", "nodes": [socks_node("git-socks-upstream")]},
                {
                    "name": "git-egress-hop",
                    "nodes": [{
                        "name": "git-egress",
                        "addr": f'{os.environ["GIT_EGRESS_HOST"]}:{os.environ["GIT_EGRESS_PORT"]}',
                        "connector": {
                            "type": "http",
                            "auth": {
                                "username": os.environ["GIT_EGRESS_USERNAME"],
                                "password": token,
                            },
                        },
                        "dialer": {
                            "type": "tls",
                            "tls": {
                                "secure": tls_secure,
                                "serverName": os.environ["GIT_EGRESS_HOST"],
                            },
                        },
                    }],
                },
            ],
        },
    ],
    "log": {
        "output": "stderr",
        "level": os.environ["GOST_LOG_LEVEL"],
        "format": "json",
    },
}

path = Path(os.environ["GOST_CONFIG"])
path.write_text(json.dumps(config))
path.chmod(0o600)
PY

"$GOST_BIN" -C "$gost_config" >"$log_dir/gost.log" 2>&1 &
bridge_pid=$!

await_listeners GOST "$bridge_pid" "$LOCAL_HTTP_PROXY_PORT" "$LOCAL_GIT_PROXY_PORT"
printf 'Runner loopback proxies ready (HTTP %s, Git %s, SOCKS %s)\n' \
  "$LOCAL_HTTP_PROXY_PORT" "$LOCAL_GIT_PROXY_PORT" "$upstream_port"
rm -f "$gost_config"

runner_proxy="http://${LOCAL_HTTP_PROXY_HOST}:${LOCAL_HTTP_PROXY_PORT}"
export HTTP_PROXY="$runner_proxy" HTTPS_PROXY="$runner_proxy"
export http_proxy="$runner_proxy" https_proxy="$runner_proxy"
unset ALL_PROXY all_proxy FTP_PROXY ftp_proxy
export NO_PROXY="$RUNNER_NO_PROXY"
export no_proxy="$RUNNER_NO_PROXY"

export ACTIONS_RUNNER_INPUT_JITCONFIG="$(cat "$jit_file")"
rm -f "$jit_file"

cd "$run_dir"
./run.sh
