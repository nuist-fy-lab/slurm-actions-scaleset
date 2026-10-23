# slurm-actions-scaleset（GitHub Actions Slurm 弹性 Runner 适配器）

[English](README.md) | **简体中文**

面向官方 GitHub Actions Runner Scale Set 客户端的轻量级 Slurm 集群调度适配器。

## 项目概览

`slurm-actions-scaleset` 用于将 GitHub Actions Runner Scale Set 对接至高性能计算（HPC）Slurm 集群。GitHub 官方服务端负责工作流排队、长轮询（Long Polling）、任务确认与即时（JIT）Runner 配置生成；本项目仅在集群登录节点作为轻量级控制器运行，将所需的 Runner 并发容量按需转换为计算节点上的临时 Slurm 作业。

```text
GitHub Actions Scale Set API
             │
             │ 长轮询与 JIT Runner 配置下发
             ▼
登录节点控制器 (slurm-actions-scaleset)
             │
             ├── 单次模式 (One-Shot) ──► 每个 CI 任务提交独立 sbatch 作业
             └── 资源池模式 (Pool)   ──► 滚动租约 Slurm 分配 (.req 队列唤醒)
                                                │
                                                ▼
                                  计算节点一次性 JIT Runner 执行
```

## 运行模式

### 1. 单次作业模式（One-Shot Mode，默认）

每当有 GitHub Actions 任务到达时提交一个独立的 Slurm 作业，任务执行完毕后立即退出并释放计算资源：

- **默认资源配额**：`PARTITION=p1shr`、`CPUS=4`、`MEMORY=16G`、`WALLTIME=00:30:00`、`MAX_RUNNERS=1`；
- **短时回填友好**：30 分钟硬时限便于 Slurm 调度器利用碎片回填窗口（backfill）快速分配节点；
- **纯净生命周期**：每个 Runner 仅执行单个 GitHub 作业，完成后自然退出并在 Slurm 中记录为 `COMPLETED`。

### 2. 滚动租约资源池模式（Pool Mode，可选）

针对高频、短时的日常 CI 任务，可在配置中开启 `POOL_MODE='true'` 并配合 `scripts/pool-worker.sh` 使用，以消除每次任务重复排队等待 Slurm 分配的延迟：

- **按需启动单实例池**：当有 CI 任务待处理时，控制器按需提交至多 1 个 Slurm 资源池作业（`4 CPUs`、`16 GiB`）；無任务时不预先占用集群节点。
- **逐任务全新 JIT Runner**：计算节点上的资源池进程监听权限为 `0700` 的私有请求目录，每收到一个 `.req` 请求即启动一个全新的单次 GitHub JIT Runner，任务结束后清理临时目录并继续复用当前 Slurm 分配。
- **滚动空闲租约（`POOL_IDLE_HOURS=72`）**：每次 CI 任务完成后重置 72 小时空闲倒计时；若连续 72 小时无新任务（或距离有限 `POOL_TIME_LIMIT` 硬时限不足 35 分钟安全余量），资源池自动优雅退出并归还计算资源，直至下一次 CI 触发时再重新申请。

> **模式切换注意**：切换 `POOL_MODE` 前请先停止控制器，并等待或手动取消已有的单次/资源池 Slurm 作业，避免新旧两类作业同时运行。

## 配置与计算节点网络隔离

运行时配置与执行脚本完全分离（模板位于 [`config/`](config/)）：

| 配置文件 | 职责范围 |
| :--- | :--- |
| `config/controller.conf` | GitHub 组织/仓库地址、Scale Set 名称、Slurm 分区、CPU/内存配额及资源池模式参数 |
| `config/runtime.conf` | 计算节点本地代理、Git/包管理出口路由、共享只读工具链缓存及单任务临时目录路径 |

### 计算节点出口桥接

针对计算节点无法直接访问外网的场景，Runner 会在计算节点本地回环地址（`127.0.0.1:<随机端口>`）启动轻量级 HTTP CONNECT 转 SOCKS5 桥接器（GOST `v3.3.0`）或通过 Tailscale 本地接口转发流量；计算节点 `NO_PROXY` 仅保留本地回环地址。

## 安全与运行时加固

- **单任务文件系统隔离**：CI 任务绝不写入计算节点上的共享 `$HOME` 目录。每个作业使用独立的临时 Git 全局配置、Mamba 根目录与 Conda 缓存，并通过共享文件锁安全读取不可变的公共工具链（toolcache）。
- **敏感凭据保护**：GitHub JIT 令牌、Git 凭据与代理密钥仅写入权限为 `0600` 的单任务临时配置文件，绝不通过进程命令行参数（`argv`）传递。
- **故障恢复与看门狗**：
  - 控制器以用户级 `systemd` 服务运行并设置 `KillMode=process`，重启控制器不会误杀已在计算节点运行的 Slurm 作业；
  - 每分钟执行的看门狗脚本（`scripts/watchdog.sh`）持续检查控制器心跳并强制维持 Slurm 单实例并发上限。
- **仓库自身 CI 边界**：本仓库自身的构建测试仅在组织内分支推送时于 GitHub 托管的 Ubuntu Runner 上运行，外部 PR 不会触发自托管集群环境。

## 仓库结构

```text
main.go / scaler.go / slurm.go / pool.go / heartbeat.go   Scale Set 控制器与 Slurm 调度核心
cmd/                                                      跨节点传输桥接辅助工具
config/
  controller.conf.example                                 Scale Set 与 Slurm 资源配置模板
  runtime.conf.example                                    计算节点运行环境与代理配置模板
scripts/
  start-controller.sh                                     登录节点控制器启动脚本
  compute-runner.sh                                       单次模式计算节点执行脚本
  pool-worker.sh                                          资源池模式计算节点常驻脚本
  watchdog.sh                                             心跳监测与容量守护脚本
  update-shared-toolcache.sh                              共享只读工具链更新脚本
systemd/                                                  用户级 systemd 服务与定时器单元
```
