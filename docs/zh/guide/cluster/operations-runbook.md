---
title: 集群运维手册
description: GooseDB 集群的本地与 Kubernetes 生产部署、健康探针、优雅排空、Prometheus/Grafana 监控及 logforth JSON 日志排障指南。
source: /guide/cluster/operations-runbook
---

# 集群运维手册

Coordinator 和 Worker 使用同一个 `goose` 可执行文件，都支持只读根文件系统，并会根据 Linux cgroup 限额调整线程和内存配额。Coordinator 内置离线 Web Console，无需外部作业数据库。

## 1. 用 Docker Compose 启动本机集群

从仓库根目录启动一个带 Web Console 的 Coordinator 和两个常驻 Worker。默认只在本机回环地址发布服务。

```sh
docker compose -f deploy/compose.yaml up --build -d --wait
```

在 `http://127.0.0.1:8080` 用默认开发令牌 `goose-dev-token` 打开 Web Console。可以在启动前设置 `GOOSE_CLIENT_TOKEN` 和 `GOOSE_CLUSTER_TOKEN` 来覆盖开发令牌。只有 Coordinator 接收客户端令牌。两个角色都从各自的内存文件系统读取集群令牌。

### 确认查询用到了 Worker

等 Console 的 **Cluster** 页面显示两个健康 Worker 后，在仓库根目录运行下面的命令。它使用当前源码的 Python 3.10+ 远端客户端，无需安装本地引擎。查询使用生成的整数，不需要准备数据文件。

```sh
PYTHONPATH="$PWD/python/src" python3 - <<'PY'
import os
import pygoose

token = os.environ.get("GOOSE_CLIENT_TOKEN", "goose-dev-token")
with pygoose.connect("http://127.0.0.1:8080", token=token) as db:
    job = db.submit("SELECT SUM(x) FROM range(0, 34000000) t(x)")
    job.wait(timeout=60)
    print(job.routing_mode, job.routing_reason, job.needed_workers)
    print(job.result().fetchone())
PY
```

总和应为 `(577999983000000,)`。若第一行是 `DistributedCluster warm_lease 2`，说明这次查询复用了两个 Worker。若看到 `LocalScaleUp`，请根据[调度原因](/zh/guide/cluster/coordinator-and-workers)检查预热进度或成本判断。

### 调整容量和停止服务

可以临时增加两个 Worker。若需长期保留四个，请同步把 Compose 文件中 Coordinator 的 `--min-workers` 改为 4。

```sh
docker compose -f deploy/compose.yaml up -d --scale worker=4
```

用完后执行 `docker compose -f deploy/compose.yaml down`。该命令保留 Coordinator 的临时卷。如果之前的测试留下了 root 拥有的卷并在启动时遇到 `Permission denied`，可在启动前设置 `COMPOSE_PROJECT_NAME` 为新的项目名，使用新卷。

## 2. 生产级 Kubernetes 部署与健康探针

两个 Deployment 默认使用 `goose:local`。先让节点能获取该镜像，或把两个清单改成可访问的同一版本。Worker 初始副本数为零。选择一种容量管理方式。

- **固定两个 Worker**。先在 `worker.yaml` 的 `args` 中移除 `--idle-exit-secs` 及其值 `120`，避免空闲进程退出后被 Deployment 反复重启。应用清单后，按下文设置最小容量和副本数。
- **按需扩缩**。保留默认副本数，并准备好 KEDA 或其他控制器来读取目标容量。

创建客户端和内部集群凭据，然后应用三个清单。

```sh
kubectl create secret generic goose-auth \
  --from-file=token=/secure/path/to/client-token \
  --from-file=cluster-token=/secure/path/to/cluster-token

kubectl apply -f deploy/k8s/coordinator.yaml \
              -f deploy/k8s/worker.yaml \
              -f deploy/k8s/networkpolicy.yaml
```

固定容量时，等待 Coordinator 更新完成后再启动 Worker。

```sh
kubectl set env deployment/goose-coordinator GOOSE_MIN_WORKERS=2
kubectl rollout status deployment/goose-coordinator
kubectl scale deployment/goose-worker --replicas=2
kubectl rollout status deployment/goose-worker
```

若选择 KEDA，跳过上面的固定容量命令。在已安装 KEDA 的集群应用下面的清单，允许在 0 到 16 个副本之间调整。

```sh
kubectl apply -f deploy/k8s/keda-scaledobject.yaml
```

内置清单遵循以下生产基线：

- **存活与就绪探针**：Coordinator 暴露 `GET /healthz`（进程存活）与 `GET /readyz`（工作区加载完成且就绪；进入优雅排空后立即返回非就绪状态以便网关摘流）。
- **受限 Pod 安全标准（`restricted`）**：启用 `runAsNonRoot: true`、UID/GID `10001`、`seccompProfile: RuntimeDefault`、`readOnlyRootFilesystem: true`、`allowPrivilegeEscalation: false`、`capabilities.drop: [ALL]`，并将密钥卷权限设为 `0400`。
- **零停机滚动更新**：配置 `RollingUpdate`（`maxUnavailable: 0`、`maxSurge: 1`）、`SIGTERM` 前执行 `preStop: sleep 5`，以及 `terminationGracePeriodSeconds: 40`（大于 `goose` 默认的 `--drain-timeout-secs 25`）。
- **cgroup 自动定容**：Worker 默认省略 `--threads` 与 `--memory-limit`，使执行线程数、算子内存池（容器上限的 `50%` 平分给 4 个槽位）与 Shuffle 收件箱上限（容器上限的 `15%`）随 Pod 资源规格自动缩放。
- **网络策略隔离（`networkpolicy.yaml`）**：Worker RPC 端口 `9001` 仅允许 `app: goose-coordinator` 与同集群 `app: goose-worker` Pod 访问；Coordinator 端口 `8080` 承载客户端 API、Web Console、健康探针与 Worker 心跳注册。

## 3. 零停机升级与协议兼容性

当前 Worker 内部通信协议版本为 **v1**，握手与作业准入阶段都会校验交换哈希与 CTE 剖析标识的布局标记：

- **协议版本与布局标记未变**：先按 `RollingUpdate` 滚动升级 `goose-coordinator`，再滚动升级 `goose-worker`。
- **跨越协议版本或布局变更**：
  1. 确保入口网关按 `X-Goose-Coordinator-Id` 开启粘性路由，或部署一套短暂并行的蓝绿集群。
  2. 将 Coordinator 与 Worker 同步切换至同一镜像版本，随后在 Web Console 的 **Cluster** 页面或通过指标 `goose_healthy_workers == goose_desired_workers` 确认所有节点处于 `HEALTHY` 状态。

## 4. 无重启热重载 `Goosefile`

更新 `ConfigMap/goose-workspace`（或宿主机上的 `/etc/goose/Goosefile`）后，向 `goose serve` 进程发送 `SIGHUP`：

```sh
kill -HUP "$(pidof goose)"
```

Coordinator 会在后台重新解析并校验新 `Goosefile`，通过后原子替换至新会话。正在运行的查询继续基于原有快照完成；若新文件存在语法错误或不可达挂载，服务端会记录错误并完整保留上一版生效配置。

## 5. 优雅排空（Drain）与节点维护

在对宿主机进行维护或缩容前，可通过 Web Console（**Cluster → Drain**）或管理员 HTTP 接口（需 `cluster:admin` 权限）优雅排空指定 Worker：

```sh
curl -X POST http://goose-coordinator:8080/api/v1/admin/workers/goose-worker-abcde/drain \
  -H "Authorization: Bearer $GOOSE_ADMIN_TOKEN"
```

进入排空状态后，Worker 不再接收新任务。等待活跃分片完成，再停止进程或由控制器删除实例。池的 `--idle-ttl-secs` 负责标记需要排空的空闲 Worker。进程自身的空闲退出由 `--idle-exit-secs` 控制。当池的目标容量为零且没有活跃或排队的查询时，`scale_to_zero_ready` 为真。实际副本数需要另外核对。

## 6. 无停机凭据轮换

- **客户端 JWT / OIDC 或静态令牌**：使用 OIDC 时直接在身份提供商（IdP）轮换密钥（JWKS 自动刷新）；使用静态作用域令牌时，先在 `server.toml` 的 `[[auth.tokens]]` 中追加新令牌摘要并滚动重启 Coordinator，待客户端切换完毕后再移除旧条目。
- **内部集群令牌（`--cluster-token-file`）**：更新 `Secret/goose-auth` 后同步滚动 Worker 与 Coordinator；若有长耗时批处理任务不能中断，建议使用蓝绿集群平滑切流。

## 7. 监控告警（Prometheus 与 Grafana）

`goose serve` 在 `GET /metrics` 暴露 Prometheus 文本格式指标（需 `cluster:admin` 权限，`deploy/k8s/coordinator.yaml` 已预置抓取注解）：

- **Prometheus 告警规则**：应用 [`deploy/observability/prometheus-alerts.yaml`](https://github.com/GeeseLabs/GooseDB/blob/main/deploy/observability/prometheus-alerts.yaml)，覆盖 Coordinator 存活、排空卡死、扩容超时、队列积压、I/O 争用与 L2 磁盘缓存过载告警。
- **Grafana 监控看板**：导入 [`deploy/observability/grafana-dashboard.json`](https://github.com/GeeseLabs/GooseDB/blob/main/deploy/observability/grafana-dashboard.json)，实时观测 Worker 弹性副本、活跃/排队并发、L1/L2 对象缓存命中率、查询延迟与磁盘溢写速率、I/O 队列压力及多租户 WFQ 资源占比。

## 8. 分布式 `logforth` JSON 日志关联排障

`goose serve` 与 `goose worker` 通过 `logforth` 向 `stderr` 输出结构化执行日志，每条执行事件对应一行 JSON 对象（启动横幅同样写往 `stderr`）。从采集的日志文件中提取纯执行事件流：

```sh
jq -Rc 'fromjson? | select(.event != null)' coordinator.stderr > coordinator.jsonl
```

节点启动事件会记录服务版本、线程数、内存上限、文件描述符上限与 `--scratch-dir` 所在文件系统的可用字节数；Worker 启动事件还会列出共享内存池、Shuffle 收件箱预算与默认单阶段内存上限（`null` 表示无上限或不适用）。排查某条分布式作业时，按以下顺序跨节点关联事件：

1. **核对调度决策（`scheduling_decision`）**：按公开的 `job_id` 检索该记录，查看候选节点与最终选定的 Worker 列表，同时核对请求并行度、实际获批宽度、租用槽位数以及被排除的节点原因。
2. **排查缺失或离线节点**：若目标 Worker 未被选中，比对其注册代数与 `worker_offline` 或 `worker_probe_failed` 事件（心跳超时与传输层探测失败具有不同原因码）。Worker 会记录失败心跳及是否触发重新注册；结合 Worker 的 `registration_failed` 与 Coordinator 告警中的 Worker ID 和 HTTP 状态码，即可定位底层探测错误码与 OS `errno`（正常心跳不会逐周期刷屏）。
3. **跨节点追踪分片（`execution_id`）**：从 Coordinator 的 `execution_started.execution_id` 关联到各 Worker 本地日志。每条 `fragment_dispatch` 记录标明阶段号、逻辑分片、目标 RPC 地址与重放标记（`replay`）；Worker 以相同的 `execution_id` 记录分片启动与终态结果（当前事件不可用的字段输出为 JSON `null`）。
4. **审视成功执行的资源水位**：检查输出行数、算子输出字节、扫描字节、耗时微秒数、落盘字节与峰值内存。在 Linux 上，文件描述符峰值（FD peak）在分片边界及执行期间约每 `100 ms` 对进程级 `/proc/self/fd` 采样一次（自动扣除采样自身打开的描述符；并发分片共享进程级计数，不支持的平台输出 `null`）。
5. **定位失败与恢复事件**：将终态错误码与 OS `errno` 关联至对应的资源事件——文件类别会明确区分保留交换帧、接收端批次、算子溢写文件与数据源文件，传输探测错误则定位具体套接字；恢复记录会标明触发的是单阶段分片重放（Fragment Replay）还是整作业重试。

默认日志过滤级别为 `warn,goose_execution=info`。如需在基准对比时彻底关闭执行事件输出，可在 Coordinator 与所有 Worker 上设置 `RUST_LOG=warn,goose_execution=off`。所有结构化执行事件均自动剥离 SQL 原文、凭据、请求体与行数据。

## 9. 常见故障现象与快速处理

| 故障现象 | 常见原因 | 排查与处理措施 |
| --- | --- | --- |
| 启动报错 `non-loopback bind requires auth` | 监听 `0.0.0.0` 但未配置客户端或集群认证参数 | 挂载 `--token-file` 与 `--cluster-token-file`（本地测试可用 `--dev-token`） |
| 作业长时间停留在 `PROVISIONING` | 外部伸缩器未拉起 Worker、`cluster-token` 不一致、Worker 广播的 `POD_IP` 不可达或端口 `9001` 被拦截 | 对比 `goose_desired_workers` 与 `goose_healthy_workers`，检查 Worker 日志、`POD_IP` 与 `networkpolicy.yaml` |
| 返回 `401 Unauthorized` 或 `403 AccessDenied` | 令牌缺失/过期、权限作用域不足（`/api/v1/cluster*`、`/api/v1/cache*`、`/api/v1/admin/*` 需 `cluster:admin`），或请求内含受限的本地/内网路径 | 核对令牌作用域；将共享目录挂载声明在服务端 `Goosefile` 中，不要在客户端请求里传本地路径 |
| `POST /api/v1/jobs` 返回 `409 Conflict` | 复用了相同的 `idempotency_key`，但 SQL、参数、`workspace` 或 `stage_execution_mode` 发生变化 | 每次修改查询文本或会话参数时生成新的 `idempotency_key` |
| 返回 `429 Too Many Requests` | 达到租户或调用方主体的并发配额上限 | 查看 `goose_tenant_active_queries` 与 `goose_queued_jobs`，或调高 `PrincipalQuota.max_concurrency` |
| 内存不足（OOM）或大量磁盘落盘 | 宽表关联或高基数聚合超出单阶段内存预算 | 确认 `/scratch` 挂载在磁盘 `emptyDir`（而非内存 `tmpfs`），在控制台 **Profile DAG** 检查落盘算子，将大型多阶段 ETL 切换为 `stage_execution_mode = "batch"` 或调高 Worker 内存上限 |
| 多 Coordinator 负载均衡下轮询 `/api/v1/jobs/{id}` 返回 `404` | 后续轮询请求落到了另一台无共享状态的 Coordinator | 在负载均衡器上按 `X-Goose-Coordinator-Id`（或会话亲和性）开启粘性路由 |
