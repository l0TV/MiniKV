# MiniKV

MiniKV 是一个 C++17 分布式 KV 数据库。它把项目范围控制在三节点复制集，重点展示 Linux 网络编程、并发控制、WAL 持久化以及 Raft 的核心路径。

> 这不是生产级数据库。它实现 Raft 的基础选举和日志复制，但没有成员变更、快照安装、分片、租约读和完整的磁盘 `fsync` 策略。

## 已实现

- `PUT`、`GET`、`GET_LOCAL`、`GET_LINEARIZABLE`、`DEL`、`STATUS`
- 随机选举超时、RequestVote、Leader 心跳
- 多数派日志复制和提交后应答
- 节点掉线后的重新选主
- 落后节点的日志逐批追赶
- WAL、任期、投票和提交位置持久化
- 写请求自动重定向到 Leader
- `GET`/`GET_LINEARIZABLE` 使用 Raft ReadIndex 实现线性一致读
- `GET_LOCAL` 直接读取本地状态机，允许从 Follower 返回可能滞后的数据
- 基于 `epoll` + `eventfd` 的非阻塞 I/O Reactor
- 有界工作线程池与 `server_busy` 背压保护
- 客户端和节点间 RPC 的线程内连接复用
- 无第三方运行时依赖的 TCP 文本协议

## 架构

```text
Client
  │ PUT / GET / GET_LOCAL / DEL / STATUS
  ▼
┌──────────┐       RequestVote / AppendEntries       ┌──────────┐
│ Node n1  │◄───────────────────────────────────────►│ Node n2  │
│ TCP/Raft │                                         │ TCP/Raft │
│ WAL + KV │◄──────────────────┐                     │ WAL + KV │
└──────────┘                   │                     └──────────┘
                               ▼
                         ┌──────────┐
                         │ Node n3  │
                         │ TCP/Raft │
                         │ WAL + KV │
                         └──────────┘
```

每个节点只有一个 TCP 端口，既接收客户端命令，也处理节点间 RPC。状态机使用 `std::unordered_map`，Raft 日志以追加文件保存。

## Linux 构建

需要 GCC 9+ 或 Clang 10+、CMake 3.16+。

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
```

源码使用 POSIX Socket，Windows 用户请在 WSL2 或 Linux 虚拟机中构建。

## 启动三节点

第一次使用需要给脚本执行权限：

```bash
chmod +x scripts/*.sh
./scripts/start_cluster.sh
```

查看各节点状态：

```bash
./build/minikv client --addr 127.0.0.1:7001 status
./build/minikv client --addr 127.0.0.1:7002 status
./build/minikv client --addr 127.0.0.1:7003 status
```

写请求连接到 Follower 时，会根据已知 Leader 地址自动重定向；线性一致读和本地非一致性读都可直接请求任意节点：

```bash
./build/minikv client --addr 127.0.0.1:7001 put name Alice
./build/minikv client --addr 127.0.0.1:7002 get name
./build/minikv client --addr 127.0.0.1:7003 get-local name
./build/minikv client --addr 127.0.0.1:7003 del name
```

`get` 和 `get-linearizable` 是线性一致读：若请求到达 Follower，Follower 会先向已知 Leader 发起内部 `RI`（ReadIndex）请求；Leader 完成本任期提交与 quorum 确认后返回 `(term, read_index)`，Follower 校验任期、等待自身状态机应用至该索引，再从本地返回数据。`get-local` 是非一致性读：不做 Leader 检查、不等待 quorum，直接读取当前节点已经应用的本地状态，因此可能看到旧值。

运行包含 Leader 宕机的冒烟测试：

```bash
./scripts/smoke_test.sh
```

停止集群：

```bash
./scripts/stop_cluster.sh
```

## 手动启动方式

```bash
NODES='n1@127.0.0.1:7001,n2@127.0.0.1:7002,n3@127.0.0.1:7003'
./build/minikv server --id n1 --nodes "$NODES" --data ./data/n1
./build/minikv server --id n2 --nodes "$NODES" --data ./data/n2
./build/minikv server --id n3 --nodes "$NODES" --data ./data/n3
```

三个命令需要分别在不同终端执行。节点地址同时是监听和通告地址，因此不能把不可访问的 `0.0.0.0` 当作节点地址。

## 协议示例

线上协议是一行一条消息，以 Tab 分隔。Key 和 Value 使用十六进制编码，因此可以安全包含空格和特殊字符。

```text
PUT<TAB>6e616d65<TAB>416c696365
GET<TAB>6e616d65
GET_LOCAL<TAB>6e616d65
GET_LINEARIZABLE<TAB>6e616d65
DEL<TAB>6e616d65
STATUS
```

内部 RPC 使用 `RV`（RequestVote）、`AE`（AppendEntries）以及 `RI`/`RIR`（Follower 向 Leader 请求/响应 ReadIndex）。协议刻意保持简单，便于抓包和调试。

## 建议的后续迭代

1. 给 WAL 增加 CRC32、分段和 `fdatasync` 策略。
2. 实现 Raft Snapshot 与 InstallSnapshot，避免日志无限增长。
3. 增加 YCSB 风格压测，记录吞吐、P50/P99 延迟和火焰图。
4. 将 `unordered_map` 替换成 SkipList + SSTable，升级为 LSM 存储引擎。

## 设计限制

- 节点列表是静态的，只适合固定三节点或小规模实验。
- 每条已提交日志都会更新元数据文件，优先保证逻辑清晰，没有做 group commit。
- 日志冲突时会重写日志文件，便于理解但不适合大日志。
- I/O 层使用一个 `epoll` Reactor，业务处理使用固定大小工作线程池；每条连接同一时刻只执行一个请求，以确保响应顺序。
- 连接复用以“调用线程 + 目标节点”为粒度，尚未实现跨线程共享的连接池。
- ReadIndex 复用当前任期的 AppendEntries quorum 确认；Follower 强读还需等待本地 apply 追上 `read_index`。尚未实现独立的 ReadIndex 请求批次和租约读优化。

这些限制适合在面试中主动说明：先明确最小正确范围，再给出生产化演进路线。
