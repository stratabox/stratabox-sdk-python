# StrataBox Python SDK（`stratabox`）

**面向 [StrataBox](https://github.com/stratabox/stratabox) 高密度可组合弹性沙箱平台的统一异步与同步 Python SDK —— 专为 Agentic RL 训练与大规模代码评测打造。**

[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB.svg)](pyproject.toml)
[![Typing: PEP 561](https://img.shields.io/badge/Typing-PEP%20561%20Typed-blue.svg)](stratabox/py.typed)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/License-MIT%20OR%20Apache--2.0-green.svg)](LICENSE-MIT)
[![CI](https://github.com/stratabox/stratabox-sdk-python/actions/workflows/ci.yml/badge.svg)](.github/workflows/ci.yml)

[English](README.md) | [简体中文](README_CN.md)

---

## 目录

- [核心特性](#核心特性)
- [安装](#安装)
- [快速开始](#快速开始)
  - [异步客户端（`StrataBoxClient`）与批量沙箱组（`SandboxGroup`）](#异步客户端strataboxclient与批量沙箱组sandboxgroup)
  - [同步客户端（`SyncStrataBoxClient`）— 适配 TRL、Jupyter 与 OpenRLHF](#同步客户端syncstrataboxclient-适配-trljupyter-与-openrlhf)
- [核心工作流](#核心工作流)
  - [平行宇宙分叉（`fork`）、全双工 WebSocket PTY（`connect_pty`）与预览 URL](#平行宇宙分叉fork全双工-websocket-ptyconnect_pty与预览-url)
  - [零拷贝原始二进制流与 Direct-Edge 直连票据](#零拷贝原始二进制流与-direct-edge-直连票据)
  - [L7 时间机器防污染网关与有状态容器 GPU/MIG](#l7-时间机器防污染网关与有状态容器-gpumig)
  - [不可变分层管理与上传（`upload_layer`）](#不可变分层管理与上传upload_layer)
  - [批量写文件、目录打包上传与 Upperdir 差异审计](#批量写文件目录打包上传与-upperdir-差异审计)
  - [统一后端切换（`run_sandbox`）与闲置自动暂停](#统一后端切换run_sandbox与闲置自动暂停)
  - [集群沙箱查询、按项目一键清理与分层 IAM](#集群沙箱查询按项目一键清理与分层-iam)
  - [无状态快路径（`FnCall`）、流式终端、内部 HTTP、防火墙热更新与 `pack_diff`](#无状态快路径fncall流式终端内部-http防火墙热更新与-pack_diff)
- [高并发韧性：`429` / `503` 退避重试与连接池](#高并发韧性429--503-退避重试与连接池)
- [强类型异常体系与 O(1) `SandboxId` 解析器](#强类型异常体系与-o1-sandboxid-解析器)
- [测试与实机集群集成测试](#测试与实机集群集成测试)
- [StrataBox 官方 SDK 生态](#stratabox-官方-sdk-生态)
- [开源协议](#开源协议)

---

## 核心特性

- **异步与同步接口 100% 对齐 & 零参数开箱即用**：
  - `StrataBoxClient()` 与 `SyncStrataBoxClient()` 支持零参构造，按 `显式参数 > STRATABOX_ENDPOINT / STRATABOX_TOKEN > http://127.0.0.1:18080 / stratabox-root-token` 自动解析连接配置。
  - 提供 `stratabox.local_cluster()` 托管本地 `stratabox-daemon cluster`（默认 `127.0.0.1:0` 自动分配空闲端口），同时支持 `async with` 与 `with` 上下文零泄漏回收。
  - `StrataBoxClient` 基于 `httpx.AsyncClient` 构建，所有 `run_*` 与 `run_*_group` 返回兼具 `Awaitable` 与 `AsyncContextManager` 能力的双态句柄，支持直接 `async with client.run_container(...) as sbx:` 免 `await` 写法（同时完全兼容 `await` 与 `async with await`）。
  - `SyncStrataBoxClient` 内置独立后台守护 `asyncio` 事件循环线程，在 Jupyter Notebook、TRL、OpenRLHF 等已经存在运行中事件循环的环境中也可零冲突同步调用。
- **统一覆盖全部 4 种 StrataBox 执行后端**：
  - `FnCall`（`run_fncall`）：`< 5 ms` 常驻暖进程池无状态执行。
  - `Container`（`run_container`）、`MicroVm`（`run_microvm`）、`FullVm`（`run_vm`）—— 亦可通过统一入口 `run_sandbox(StrataBoxSandboxRunArgs(backend=..., base_layer=..., init_dirs=[...]))` 无缝切换后端并在启动时零额外 RPC 预建目录。
- **RL 批量 Rollout 编排（`SandboxGroup` & `SyncSandboxGroup`）**：
  - 支持同构批量 `(args, count=G)` 与异构任务列表 `[args_0, ...]`，内置受控并发（`concurrency`）、严格保序、`run_shell_all()` / `write_file_all()` / `refresh_all()` / `pause_all()` / `resume_all()` / `stop_all()` 以及部分失败自动回滚（`cleanup_on_error=True`）。
- **HTTP 不可变镜像层管理与零落盘流式上传（`/v1/layers`）**：
  - `upload_layer` 支持上传本地目录、`.tar`/`.tar.gz` 文件或原始字节流为只读 EROFS 层；`upload_layer_stream` 支持直接传入 `source_stream`（异步/同步字节流）零落盘直传，配套 `layer_exists`、`get_layer`、`list_layers` 与 `delete_layer`。
- **平行宇宙分叉（`sandbox.fork`）、全双工 WebSocket PTY 与无状态预览地址**：
  - `async with sbx.fork(count=8) as branches:`（`POST /v1/sandboxes/{id}/fork`，`1..128`）对运行中 `Container`、`MicroVm` 或 `FullVm` 拍一次瞬态快照并毫秒级扇出 $N$ 个独立克隆沙箱（支持 `SnapshotRestoreMode.AUTO` / `FILE` / `UFFD`，自动实现冷节点 `UFFD` $\rightarrow$ 热节点 `file` 页缓存共享）。
  - `async with sbx.connect_pty("/bin/bash", cols=120, rows=40) as pty:` 提供零第三方依赖的 RFC 6455 全双工 WebSocket 终端（`GET /v1/sandboxes/{id}/pty`），支持二进制 `stdin`/`stdout`、`resize(cols, rows)`、`send_signal()` 与 `send_eof()`。
  - `sbx.preview_url(8000, domain="sandbox.yourdomain.com")` 生成 $O(1)$ 无状态通配符子域名预览地址（`https://8000-<sandbox_id>.sandbox.yourdomain.com`）。
- **零拷贝原始二进制流、Direct-Edge 直连票据与冻结态 `openat2` I/O**：
  - `upload_file_stream`、`download_file_stream` 与 `download_tar_stream`（`/files/raw`、`/files/tar_stream`）以 $O(1)$ 内存流式传输超大文件与目录；传入 `direct_edge=True` 时自动签发/复用短时效 HMAC-SHA256 直连票据（`create_transfer_ticket`、`x-stratabox-transfer-ticket`）旁路 `ApiServer` 直连 Edge；对 `PAUSED` 容器读取文件直接命中宿主机 `openat2` 零唤醒快速路径（`auto_resumed=False`）。
- **L7 时间机器防污染网关与有状态容器 GPU/MIG**：
  - 原生支持 `knowledge_cutoff="2025-03-01"`（PyPI/npm 时间截止回滚）与 `blocked_repos=["django/django"]`（Git/HTTP/SNI 拦截），以及有状态容器和 `FnCall` 的 `gpu_mode`（`"none" | "shared" | "exclusive_mig"`、`gpu_count`、`sbx.info.allocated_gpus`）。
- **单次 RPC 批量文件系统、Tar 双向传输与 Upperdir 差异检测**：
  - 提供 `write_files`、`upload_tar`、`download_tar`（内置防路径穿越与符号链接逃逸安全解压）与 `list_modified_files`（精确区分 `added` / `modified` / `deleted` / `opaque_dir`），同时支持单文件读写、目录列表、`stat` 与删除。
- **自动闲置暂停（`idle_auto_pause_ms`）与透明唤醒**：
  - 在任意运行参数中配置 `idle_auto_pause_ms` 或手动调用 `pause()` 后，命令执行 / PTY / 流式 / HTTP 请求到达时透明自动唤醒（`x-stratabox-auto-resumed: true`），而冻结态容器的文件读写保持 `PAUSED` 零唤醒（`~0.1 ms`，`x-stratabox-auto-resumed: false`）。
- **生产级退避重试与完整类型标注**：
  - 内置 `429` / `503` 等抖动指数退避重试（优先遵循 `Retry-After`）、高并发连接池（默认 `max_connections=1024`）、默认 `trust_env=False` 免疫宿主机代理变量、PEP 561 `stratabox/py.typed` 完整静态类型支持，以及与协议错误码直接对应的异常体系。

---

## 安装

PyPI 分发包名为 **`stratabox`**，Python 导入包名为 **`stratabox`**。要求 **Python 3.11+**。

```bash
# 从 PyPI 安装
pip install stratabox

# 或直接从 GitHub 安装
pip install git+https://github.com/stratabox/stratabox-sdk-python.git

# 本地开发与测试依赖
pip install -e ".[dev]"
```

---

## 快速开始

### 异步客户端（`StrataBoxClient`）与批量沙箱组（`SandboxGroup`）

```python
import asyncio
from stratabox import (
    QoSClass,
    StrataBoxClient,
    StrataBoxContainerRunArgs,
)


async def main() -> None:
    # 零参数自动解析：显式传参 > STRATABOX_ENDPOINT / STRATABOX_TOKEN > http://127.0.0.1:18080
    async with StrataBoxClient() as client:
        args = StrataBoxContainerRunArgs(
            base_layer="base:default",
            memory_limit_mb=512,
            cpu_cores_limit=2,
            qos_class=QoSClass.LS,
            idle_auto_pause_ms=30_000,
        )

        # 直接 `async with`（免冗余 `await`），退出上下文时自动销毁沙箱
        async with client.run_container(args) as sbx:
            res = await sbx.run_shell("echo 'hello from stratabox' && python3 -V")
            print(res.stdout.strip())

        # GRPO / RL 批量沙箱组：受控并发创建、批量并发执行、失败自动回滚、退出自动全量回收
        async with client.run_container_group(
            args,
            count=8,
            concurrency=8,
            cleanup_on_error=True,
        ) as group:
            outputs = await group.run_shell_all([f"echo rollout-{i}" for i in range(len(group))])
            print([o.stdout.strip() for o in outputs if not isinstance(o, BaseException)])

            await group.pause_all()
            await group.resume_all()


if __name__ == "__main__":
    asyncio.run(main())
```

### 同步客户端（`SyncStrataBoxClient`）— 适配 TRL、Jupyter 与 OpenRLHF

`SyncStrataBoxClient` 完整镜像 `StrataBoxClient` / `Sandbox` / `SandboxGroup` 的全部接口，并通过私有后台守护线程运行底层事件循环 —— 在 Jupyter Notebook、TRL 训练器或 OpenRLHF 同步奖励函数中调用时，绝不会触发 `asyncio.run() cannot be called from a running event loop` 冲突。

```python
from stratabox import StrataBoxContainerRunArgs, SyncStrataBoxClient

with SyncStrataBoxClient(
    endpoint="http://127.0.0.1:18080",
    token="stratabox-root-token",
) as client:
    with client.run_container(
        StrataBoxContainerRunArgs(base_layer="base:default", memory_limit_mb=512)
    ) as sbx:
        sbx.write_files({"/workspace/check.py": "print('sync ok')\n"})
        result = sbx.run_shell("python3 /workspace/check.py")
        print(result.stdout.strip())

    with client.run_container_group(
        StrataBoxContainerRunArgs(base_layer="base:default", memory_limit_mb=256),
        count=4,
    ) as group:
        group.pause_all()
        group.resume_all()
```

---

## 核心工作流

### 平行宇宙分叉（`fork`）、全双工 WebSocket PTY（`connect_pty`）与预览 URL

```python
from stratabox import SnapshotRestoreMode, StrataBoxContainerRunArgs

async with client.run_container(StrataBoxContainerRunArgs(base_layer="base:default")) as sbx:
    # 1. 全双工 WebSocket PTY（`GET /v1/sandboxes/{id}/pty`）
    async with sbx.connect_pty("/bin/sh", cols=120, rows=40) as pty:
        await pty.resize(160, 50)
        await pty.send("echo hello-pty && exit\n")
        async for chunk in pty:
            print(chunk.decode("utf-8", errors="replace"), end="")
        assert await pty.wait() == 0

    # 2. 无状态 O(1) 通配符子域名预览地址（`https://8000-<id>.sandbox.example.com`）
    url = sbx.preview_url(8000, domain="sandbox.example.com")
    print("预览地址:", url)

    # 3. 平行宇宙分叉（`POST /v1/sandboxes/{id}/fork`, count=1..128，适用于 Step-GRPO / MCTS）
    async with sbx.fork(count=4, restore_mode=SnapshotRestoreMode.AUTO) as branches:
        outs = await branches.run_shell_all([f"echo branch-{i}" for i in range(len(branches))])
        print([o.stdout.strip() for o in outs if not isinstance(o, BaseException)])
```

### 零拷贝原始二进制流与 Direct-Edge 直连票据

```python
# 通过短时效 HMAC-SHA256 票据（`x-stratabox-transfer-ticket`）旁路 ApiServer，以 O(1) 内存直连 Edge 流式读写：
written = await sbx.upload_file_stream(
    "/workspace/checkpoint.bin",
    b"\x00\x01\x02\x03" * 65536,   # 支持 bytes、Path、Iterable[bytes] 或 AsyncIterator[bytes]
    direct_edge=True,
)
print(f"直连写入 {written.bytes_written} 字节")

chunks = [chunk async for chunk in sbx.download_file_stream("/workspace/checkpoint.bin", direct_edge=True)]
tar_chunks = [chunk async for chunk in sbx.download_tar_stream("/workspace", direct_edge=True)]
```

### L7 时间机器防污染网关与有状态容器 GPU/MIG

```python
from stratabox import GpuMode, StrataBoxContainerRunArgs

args = StrataBoxContainerRunArgs(
    base_layer="base:default",
    gpu_mode=GpuMode.EXCLUSIVE_MIG,
    gpu_count=1,
    knowledge_cutoff="2025-03-01",
    blocked_repos=["django/django"],
    network_rules={"pypi": True},
)
async with client.run_container(args) as sbx:
    print("已分配 GPU:", sbx.info.allocated_gpus)
```

### 不可变分层管理与上传（`upload_layer`）

直接将本地代码仓库目录、`.tar`/`.tar.gz` 压缩包或内存字节流上传到集群并编译为只读 EROFS 镜像层，随后跨节点挂载并按需清理：

```python
from stratabox import AlreadyExistsError, LayerKind, StrataBoxContainerRunArgs

layer_id = "ws/my-repo:v1"

if not await client.layer_exists(layer_id):
    info = await client.upload_layer(
        layer_id,
        "./my-repo-dir",          # 支持本地目录、.tar/.tar.gz 文件路径或原始 bytes
        kind=LayerKind.WORKSPACE,
        overwrite=False,          # 若层已存在则抛出 AlreadyExistsError (HTTP 409)
    )
    print(f"已上传 {info.layer_id} ({info.size_bytes}B, sha256={info.sha256[:12]})")

# 查询单层元数据与按前缀列举全集群健康节点上的分层
meta = await client.get_layer(layer_id)
layers = await client.list_layers(kind=LayerKind.WORKSPACE, prefix="ws/my-repo")

# 挂载到沙箱中验证
async with client.run_container(
    StrataBoxContainerRunArgs(base_layer="base:default", workspace_layers=[layer_id])
) as sbx:
    print((await sbx.run_shell("ls -la /workspace")).stdout)

# 用完后从全集群边缘节点删除该分层
await client.delete_layer(layer_id)
```

### 批量写文件、目录打包上传与 Upperdir 差异审计

一次 RPC 注入多个补丁文件或整个本地目录，并在判题阶段精准审计 OverlayFS upperdir 的所有增删改：

```python
from stratabox import FileChangeKind

async with client.run_container(
    StrataBoxContainerRunArgs(base_layer="base:default", workspace_layers=["ws/my-repo:v1"])
) as sbx:
    # 1. 单次 HTTP 请求批量写入多文件
    written = await sbx.write_files(
        {
            "/workspace/solution.py": "def solve(x): return x * 2\n",
            "/workspace/tests/test_solution.py": "from solution import solve\nassert solve(21) == 42\n",
        }
    )
    print(f"批量写入 {written.files_written} 个文件（共 {written.bytes_written} 字节）")

    # 2. 将本地目录或 tar 包一键上传并解压到沙箱目标目录
    await sbx.upload_tar("./local-fixtures", dest_dir="/workspace/fixtures")

    # 3. 精确枚举 OverlayFS upperdir 变更（added / modified / deleted / opaque_dir）
    for entry in await sbx.list_modified_files():
        if entry.change == FileChangeKind.MODIFIED:
            print(f"MODIFIED: {entry.path} ({entry.size_bytes}B)")
        else:
            print(f"{entry.change.value.upper()}: {entry.path}")
```

### 统一后端切换（`run_sandbox`）与闲置自动暂停

使用统一的 `StrataBoxSandboxRunArgs` 和 `base_layer` 在 `container`、`microvm`、`fullvm` 之间一键切换，并通过 `idle_auto_pause_ms` 在 LLM 推理空档期自动释放宿主机内存：

```python
from stratabox import BackendKind, StrataBoxSandboxRunArgs

for backend in (BackendKind.CONTAINER, BackendKind.MICROVM):
    args = StrataBoxSandboxRunArgs(
        backend=backend,
        base_layer="base:default",
        memory_limit_mb=512,
        cpu_cores_limit=2,
        idle_auto_pause_ms=15_000,   # 闲置 15 秒由 edge 自动暂停，下次请求透明唤醒
    )
    async with client.run_sandbox(args) as sbx:
        r = await sbx.run_shell("uname -srm")
        print(f"[{sbx.backend.value}] {r.stdout.strip()}")

        # 手动暂停同样返回精确的 cgroup 物理回收量与 VMA 扫描量
        paused = await sbx.pause()
        print(
            f"reclaimed={paused.cgroup_reclaimed_bytes}B "
            f"advised_vma={paused.advised_vma_bytes}B"
        )
        # 无需显式 resume，下一次命令自动唤醒
        r2 = await sbx.run_shell("echo resumed-transparently")
        assert r2.ok
```

### 集群沙箱查询、按项目一键清理与分层 IAM

按项目、状态、后端或 `task_id` 检索在线沙箱，并通过 `stop_project_sandboxes` 一键清理孤儿任务、即时归还嵌套 IAM 配额：

```python
from stratabox import Permission, ProjectQuotas, SandboxState

# 创建带配额上限与初始 Token 的子项目
sub = await client.create_project(
    name="RL Run 42",
    project_id="proj-rl-42",
    quotas=ProjectQuotas(
        max_sandboxes_total=64,
        max_cpu_cores=128,
        max_memory_mb=65536,
        max_sandboxes_per_backend={"container": 64},
    ),
    permissions=[Permission.CREATE, Permission.DELETE, Permission.PAUSE],
    issue_initial_token=True,
)

# 列举指定项目下的运行中沙箱
active = await client.list_sandboxes(
    project_id="proj-rl-42",
    state=SandboxState.RUNNING,
)
print(f"在线沙箱: {[s.sandbox_id for s in active]}")

# 一键停止该项目下全部活跃沙箱并立即释放 IAM 配额
stopped = await client.stop_project_sandboxes("proj-rl-42")
print(f"已停止 {len(stopped.stopped_ids)} 个沙箱, failed={stopped.failed}")
```

### 无状态快路径（`FnCall`）、流式终端、内部 HTTP、防火墙热更新与 `pack_diff`

```python
from stratabox import LayerKind, StrataBoxFnCallArgs, StreamChannel

# 1. 命中常驻 Python 暖进程池的毫秒级无状态 FnCall
fn = await client.run_fncall(
    StrataBoxFnCallArgs(
        language="python",
        code="import math; print(math.factorial(10))",
        use_warm_python=True,
    )
)
print(f"stdout={fn.stdout.strip()} warm_hit={fn.warm_hit}")

async with client.run_container(
    StrataBoxContainerRunArgs(
        base_layer="base:default",
        network_rules={"pypi": True, "npm": False},
    )
) as sbx:
    # 2. 交互式流式终端（支持喂入 stdin 并实时消费输出帧）
    async for frame in sbx.stream_shell(
        "python3 -c 'import sys; print(sys.stdin.read().upper())'",
        stdin="hello stream\n",
        stdin_eof=True,
    ):
        if frame.channel == StreamChannel.STDOUT:
            print(frame.text, end="")

    # 3. 沙箱内部网络命名空间 HTTP 代理
    # resp = await sbx.http_request("GET", "http://127.0.0.1:8080/health")

    # 4. 阶段感知防火墙热更新（进入评测判题前原子收紧外网白名单）
    await sbx.update_network_rules({"pypi": False, "npm": False})

    # 5. 脱敏清理构建敏感文件后，将可写层固化为新的只读 EROFS 镜像层
    packed = await sbx.pack_diff(
        layer_id="ws/built-env:v1",
        layer_kind=LayerKind.WORKSPACE,
        scrub_paths=["/tmp/build_secret.txt", "/root/.bash_history"],
    )
    print(f"已固化分层 {packed.layer_id}（脱敏剔除 {packed.scrubbed_entries} 项）")
```

---

## 高并发韧性：`429` / `503` 退避重试与连接池

`StrataBoxClient` 与 `SyncStrataBoxClient` 默认针对大规模 Agentic RL 并发洪峰进行了参数调优：

| 参数 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `max_retries` | `4` | 自动重试 `retry_statuses` 以及创建/幂等请求的瞬时连接池与网络抖动 |
| `retry_statuses` | `(429, 503)` | 优先遵循服务端 `Retry-After` 响应头，否则执行等抖动指数退避 |
| `retry_base_delay` / `retry_max_delay` | `0.05s` / `2.0s` | 退避时长 `cap * uniform(0.5, 1.0)`，其中 `cap = min(max_delay, base * 2**attempt)` |
| `max_connections` / `max_keepalive_connections` | `1024` / `256` | 面向 512+ 并发 Rollout 洪峰的高并发 `httpx.Limits` 连接池 |
| `trust_env` | `False` | 默认忽略宿主机 `HTTP_PROXY` / `HTTPS_PROXY` 环境变量，避免内网集群流量被误劫持 |

```python
client = StrataBoxClient(
    endpoint="http://127.0.0.1:18080",
    token="stratabox-root-token",
    max_retries=6,
    retry_base_delay=0.05,
    retry_max_delay=2.0,
    retry_statuses=(429, 503),
    max_connections=1024,
    max_keepalive_connections=256,
)
```

---

## 强类型异常体系与 O(1) `SandboxId` 解析器

所有服务端错误都会自动反序列化为对应的 `StrataBoxError` 子类，携带 `.code`、`.status_code`、`.message`、`.edge_id` 与 `.details` 字段：

| 协议 `ErrorCode` | HTTP 状态码 | 异常类（及 `StrataBox*` 别名） |
| :--- | :--- | :--- |
| `INVALID_ARGUMENT` | `400` | `InvalidArgumentError`（`StrataBoxInvalidArgumentError`）/ `InvalidSandboxIdError` |
| `UNAUTHORIZED` | `401` | `UnauthorizedError`（`StrataBoxUnauthorizedError`） |
| `FORBIDDEN` | `403` | `ForbiddenError`（`StrataBoxForbiddenError`） |
| `NOT_FOUND` | `404` | `NotFoundError`（`StrataBoxNotFoundError`） |
| `ALREADY_EXISTS` | `409` | `AlreadyExistsError`（`StrataBoxAlreadyExistsError`） |
| `QUOTA_EXCEEDED` | `429` | `QuotaExceededError`（`StrataBoxQuotaExceededError`） |
| `INTERNAL` | `500` | `InternalError`（`StrataBoxInternalError`）/ `TransportError`（`StrataBoxTransportError`）/ `TransportTimeoutError`（`StrataBoxTransportTimeoutError`，客户端 HTTP 传输超时，不继承 `builtins.TimeoutError`） |
| `SANDBOX_FAILED` | `502` | `SandboxFailedError`（`StrataBoxSandboxFailedError`） |
| `RESOURCE_EXHAUSTED` | `503` | `ResourceExhaustedError`（`StrataBoxResourceExhaustedError`） |
| `TIMEOUT` | `504` | `TimeoutError`（`StrataBoxTimeoutError`，服务端/命令超时，同时继承自内置 `builtins.TimeoutError`） |

客户端本地 $O(1)$ 无状态 `SandboxId` 解析与 `stratabox-proto` 逐字节对齐：

```python
from stratabox import extract_edge_id, parse_sandbox_id

parts = parse_sandbox_id("stratabox-edge-01-ctr-0123456789abcdef")
assert parts.edge_id == "edge-01"
assert parts.backend.value == "container"
assert extract_edge_id(parts.raw) == "edge-01"
```

---

## 测试与实机集群集成测试

### 离线单元测试（Mock 控制面与数据面）

无需外部依赖，覆盖全部协议 DTO、退避重试、`SyncStrataBoxClient`、分层 CRUD、批量文件与 `SandboxId` 编解码（当未设置 `STRATABOX_ENDPOINT` 时，实机集成测试会自动跳过）：

```bash
pytest -v -W error::RuntimeWarning tests
```

### 实机集群集成测试

将 `STRATABOX_ENDPOINT`（及可选的 `STRATABOX_TOKEN`，默认 `stratabox-root-token`）指向任意正在运行的 `stratabox-daemon cluster` 或 `stratabox-daemon control` 实例即可执行实机回归：

```bash
STRATABOX_ENDPOINT=http://127.0.0.1:18080 \
STRATABOX_TOKEN=stratabox-root-token \
pytest -v tests/test_live_cluster.py
```

---

## StrataBox 官方 SDK 生态

| 语言 / 组件 | 仓库地址 | 包名 |
| :--- | :--- | :--- |
| **核心平台（Rust）** | [stratabox/stratabox](https://github.com/stratabox/stratabox) | `stratabox-daemon` / `stratabox-agent` |
| **Python（本仓库）** | [stratabox/stratabox-sdk-python](https://github.com/stratabox/stratabox-sdk-python) | `stratabox`（`import stratabox`） |
| **Rust** | [stratabox/stratabox-sdk-rust](https://github.com/stratabox/stratabox-sdk-rust) | `stratabox-sdk` |
| **Go** | [stratabox/stratabox-sdk-go](https://github.com/stratabox/stratabox-sdk-go) | `github.com/stratabox/stratabox-sdk-go` |
| **JavaScript / TypeScript** | [stratabox/stratabox-sdk-js](https://github.com/stratabox/stratabox-sdk-js) | `@stratabox/sdk` |

---

## 开源协议

本项目采用双协议授权，你可以任选其一使用：

- **MIT License**（[`LICENSE-MIT`](LICENSE-MIT)）
- **Apache License, Version 2.0**（[`LICENSE-APACHE`](LICENSE-APACHE)）
