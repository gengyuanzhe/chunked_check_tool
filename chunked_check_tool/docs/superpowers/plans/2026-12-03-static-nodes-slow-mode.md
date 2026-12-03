# 绑定节点与慢速模式 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** chunked_check_tool 的 worker 整轮绑定一个节点，请求失败不换节点重试；连续失败的 worker 进入慢速模式；进度行显示 `nodes_ok=正常数/总数`，节点被隔离和恢复时 run.log 各记一行带地址的记录。

**Architecture:** 先删掉节点池和 7 处换节点重试，`newWorker` 按「worker 编号 % 节点数」绑定节点（Task 1）。新文件 `slowmode.go` 放两样东西：每个 worker 的连续失败计数（`slowMode`）和每个节点上处于慢速模式的 worker 个数（`nodeStatus`）。`Checker.Handle`、`BackupChecker.Handle`、`Lister.processPrefix` 多返回一个「算失败的出错」（404 返回 nil），三种 worker 循环据此计数，并在取下一项之前等待（Task 5–7）。最后把慢速模式和节点状态接进 `run()` / `runBackup()`（Task 8），改文档（Task 9），本地实跑（Task 10）。

**Tech Stack:** Go 1.27，`github.com/aws/aws-sdk-go-v2`，标准库 `net/http/httptest`、`log`。

**Spec:** `docs/superpowers/specs/2026-12-03-static-nodes-slow-mode-design.md`（已批准）。先读 spec §2（什么算做错）和 §4.3（什么算失败）。

## Global Constraints

- 直接在 `main` 上提交，不开分支，不 push。提交信息用英文，写清为什么改、改了什么、怎么验证的。不带 `Co-authored-by` 行。
- 所有命令在 `chunked_check_tool/`（包目录）下执行，go 用绝对路径：
  - 单个测试：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run '<Name>' -count=1 .`
  - 全量带竞态检测：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race -count=1 ./...`（2026-12-03 改动前的基线：通过，约 12.5 秒）
- gofmt 的基线（2026-12-03 改动前）：`checker_test.go`、`preflight_test.go`、`resume_list.go`、`s3client.go` 不干净。旧偏差不顺手修，也不新增；其余改过的 `.go` 文件 `gofmt -l` 不输出文件名。永远不跑不带参数的 `go fmt`。
- 不做兼容：不加对配置项 `node_isolate_threshold`、`node_recover_probe_interval` 的检测。配置解析本来就不拒绝未知字段，旧配置里残留的这两个键被忽略。
- 文件格式不变：`list_failed.txt`、`journal.txt`、各结果文件逐字节不变。
- 历史不改：`docs/superpowers/specs/` 下已有的文档。
- 404 永远不算失败：HEAD、GET、LIST 返回的 404 都一样，照常写失败文件，但不累加连续失败次数。
- 进度行里不出现节点地址；节点被隔离、恢复的两行日志里必须有地址。日志原文固定为：
  - `node <地址> isolated: worker <名字> failed <次数> times in a row (last error: <摘要>)`
  - `node <地址> recovered: worker <名字> succeeded`
  - `<名字>` 是进度行上对 worker 的叫法（`check-3`、`list-0`、`backup-1`）。
- 配置项的名字和默认值与 delete_marker_cleanup_tool 相同：`failure_threshold` 默认 3，`slow_mode_interval_sec` 默认 60。
- Task 1 的删测试清单是定好的（spec §4.6）。清单外的测试不删；发现某个测试只测换节点，先停下来告诉用户。
- 代码注释用英文，文档用平实的中文。
- 行号是 2026-12-03 的，以代码为准。

## Review Focus

spec 隐含、容易漏测的情况，每条钉进所属任务：

1. **运行结束时 worker 正处在慢速模式的等待里**：进程必须在最多一个间隔之后正常结束，不能卡住 → Task 8 `TestRunCheckFileEndsWhileItsWorkerIsInSlowMode`。
2. **连续失败中间夹着一个 404**：节点有回应，只是对象不在了，连续次数要从 404 之后重新数 → Task 5 `TestRunCheckWorkerA404RestartsTheFailureStreak`，Task 7 `TestListerRunA404RestartsTheFailureStreak`。
3. **多段对象的一段读失败**：按对象计一次失败，不管它有几段、发了几个请求 → Task 5 `TestRunCheckWorkerCountsAFailedMultipartObjectOnce`。
4. **同一个节点上的几个 worker 同时进入、同时离开慢速模式**：run.log 里只能有一行隔离、一行恢复 → Task 3 `TestNodeStatusLogsOnceWhenWorkersOnOneNodeEnterTogether`。
5. **没有 HTTP 状态码的出错（连接被拒、超时）**：要算失败，日志里也要写得看得懂 → Task 3 `TestSlowModeErrPassesEverythingButA404`、`TestErrorSummaryNamesTheStatusOrTheText`。

spec 明确决定不处理、所以不写测试的情况：所有节点都被隔离时不加特殊规则（spec §4.5）；没有绑定任何 worker 的节点始终算正常（spec §4.4）。

---

### Task 1: worker 绑定节点，删掉换节点

**Files:**
- Delete: `nodepool.go`、`noderecovery.go`、`nodepool_test.go`、`noderecovery_test.go`
- Modify: `s3client.go`（`S3Client` 的字段和注释、`NewS3Client`、`ListPage`、`handleNodeFault`、`rebuild`、`rebuildOn`、`RangeGet`、`RangeGetAt`、`HeadObject`、`DownloadRange`、`PutObjectLocal`、`CreateMultipart`、`isNodeFaultErr`、`nodeFaultSigs`、`ErrNodeDown`）
- Modify: `config.go:73-74`、`config.go:215-231`
- Modify: `main.go`（`printConfig` 里两个配置项的两行、`run` 和 `runBackup` 里创建节点池和启动恢复探测的调用、`newWorker`、`uploadBackupList`）
- Test: `s3client_test.go`、`s3client_v1_test.go`、`timeouts_test.go`、`main_test.go`、`config_test.go`、`mpoffset_test.go`、`fakes3_test.go`（注释）

**Interfaces:**
- Produces（后面所有任务依赖）：
  - `func NewS3Client(client *s3.Client, bucket string, stats *Stats, cfg *Config) *S3Client`
  - `func newWorker(cfg *Config, workerIdx int, bucket string, stats *Stats, act *workerSlot, debugLogger, listLogger *slog.Logger) S3API`，绑定 `cfg.Endpoints[workerIdx % len(cfg.Endpoints)]`
  - `func uploadBackupList(ctx context.Context, cfg *Config, bucket, backupFile string) error`
  - `Config` 里没有 `NodeIsolateThreshold`、`NodeRecoverProbeInterval`。

- [ ] **Step 1: 写两个失败的测试**

`TestS3ClientReturnsAFailedRequestAsItCame`（`s3client_test.go`）：一个 `httptest` 服务器，第一个 LIST 回 507（`<Error><Code>InsufficientStorage</Code><Message>node is bad</Message></Error>`），之后的 LIST 回带一个对象的正常页。

```go
_, _, _, err := c.ListPage(context.Background(), "p", "", false, 100)
if err == nil {
	t.Fatal("a failed request was retried: the worker must stay on its node and return the error")
}
if got := atomic.LoadInt64(&listCalls); got != 1 {
	t.Errorf("the node saw %d LIST requests, want 1", got)
}
```

`TestNewWorkerBindsEachWorkerToTheNextNode`（`main_test.go`）：三个 `httptest` 服务器，各自数收到的 HEAD（一律回 404）。`cfg.Endpoints` 按顺序是这三个。worker 0 到 4 各做一次 `HeadObject`。

```go
want := []int64{2, 2, 1} // worker 0→节点 0，1→1，2→2，3→0，4→1
for i := range want {
	if got := atomic.LoadInt64(&hits[i]); got != want[i] {
		t.Errorf("node %d saw %d HEAD requests, want %d", i, got, want[i])
	}
}
```

- [ ] **Step 2: 跑这两个测试，确认失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run 'TestS3ClientReturnsAFailedRequestAsItCame|TestNewWorkerBindsEachWorkerToTheNextNode' -count=1 .`
Expected: 编译不过（`newWorker` 的签名还没改）。

- [ ] **Step 3: 删掉换节点，改成绑定**

`s3client.go`：
- 删 `S3Client` 的 `pool`、`nodeIdx` 两个字段，删 `handleNodeFault`、`rebuild`、`rebuildOn`、`isNodeFaultErr`、`nodeFaultSigs`、`ErrNodeDown`。
- `NewS3Client` 去掉 `pool`、`nodeIdx` 两个参数。
- 删掉 7 处 `if err != nil && isNodeFaultErr(err) && c.handleNodeFault() {…}`：`ListPage`、`RangeGet`、`RangeGetAt`、`HeadObject`、`DownloadRange`、`PutObjectLocal`、`CreateMultipart`。每个函数只调用一次它的 `…Once` 函数（`PutObjectLocal` 只上传一次）。`…Once` 函数的名字和位置不动（`TestReadsCarryNoTimeoutOfTheirOwn` 按名字检查它们）。
- 改掉注释里讲换节点重试的句子（`S3Client` 类型注释、`RangeGet`、`HeadObject`、`DownloadRange`、`PutObjectLocal`）：现在的说法是「请求失败原样返回，worker 整轮留在这个节点上」。
- 去掉因此不再用到的 import。

`config.go`：删两个字段，以及默认值和校验。

`main.go`：
- `newWorker` 按上面的签名改，`log.Fatalf` 的信息里带上节点地址。
- `run`、`runBackup`：删 `pool := NewNodePool(cfg)` 和 `startNodeRecovery(…)`，`newWorker` 的调用跟着改；`run` 的注释里不再提 `NodePool`。
- `uploadBackupList` 按上面的签名改，里面的 `newWorker` 用 worker 编号 `cfg.CheckConcurrency`。
- `printConfig`：删 `node_isolate_threshold`、`node_recover_probe_interval` 两行。

- [ ] **Step 4: 清理测试**

删掉只测换节点的测试：`TestIsNodeFaultErr`、`TestS3ClientFailoverIsolateAfterThreshold`、`TestS3ClientTransientFaultRetriesOnOtherNode`、`TestS3ClientTransientFaultSingleNodeSameNode`、`TestS3ClientRequestTracingSurvivesRebind`（`s3client_v1_test.go`）、`TestLoadConfig_NodeIsolateThreshold`（`config_test.go`）。删掉 `failoverSrv` 和 `newFailoverSrv`（没有测试再用它）。

`TestS3ClientPutObjectLocalNodeFaultReopen`：它断言了两件事——换节点重试，以及 `PutObjectLocal` 发出的请求体是整个文件。只删第一件：服务器不再回 507，断言改成「一次 PUT，请求体等于文件内容」。如果仓库里已有别的测试断言了请求体，这个测试整个删掉。

两个超时测试留下「超时」这一半，删掉「换到好节点后成功」这一半：
- `TestListPageTimesOutOnANodeThatNeverAnswers`：留到耗时检查为止（报错，且不到 8 秒）。删 `isNodeFaultErr` 的断言和后面的健康节点部分。
- `TestHeadAndRangeGetTimeOutOnANodeThatNeverAnswers`：删 `good` 和 `pool`。HEAD 和 range GET 现在必须返回错误（`if err == nil { t.Fatalf("…was answered by a node that never answers") }`），并且不到 8 秒。
- 两个测试的注释里不再提重试。

改调用处：`mpoffset_test.go:119`、`mpoffset_test.go:128`、`s3client_test.go:338`、`796`、`859`、`887`、`957`、`timeouts_test.go:87`、`main_test.go:423`，按新签名传参。

注释：`fakes3_test.go` 里 `FakeS3.FailNext` 和 `s3client_test.go` 里 `TestFakeS3FailNextRetry` 的注释不再说「S3Client 的重试」，只说它是「让下一次调用失败的开关」。

- [ ] **Step 5: 验证**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go vet ./... && /Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race -count=1 ./...`
Expected: 全部通过。

Run: `grep -n 'NodePool\|handleNodeFault\|rebuildOn\|isNodeFaultErr\|nodeIdx\|node_isolate\|node_recover\|startNodeRecovery\|ErrNodeDown\|failover' *.go`
Expected: 没有输出。

- [ ] **Step 6: 提交**

```bash
git add nodepool.go noderecovery.go nodepool_test.go noderecovery_test.go s3client.go config.go main.go \
  s3client_test.go s3client_v1_test.go timeouts_test.go main_test.go config_test.go mpoffset_test.go fakes3_test.go
git commit -m "feat(nodes): bind each worker to one node and drop the failover"
```

---

### Task 2: 慢速模式的两个配置项

**Files:**
- Modify: `config.go`（结构体、常量、`LoadConfig`）
- Modify: `main.go`（`printConfig`）
- Test: `config_test.go`

**Interfaces:**
- Produces（Task 3、Task 8 依赖）：
  - `Config.FailureThreshold int`，配置项 `failure_threshold`，默认 3
  - `Config.SlowModeIntervalSec float64`，配置项 `slow_mode_interval_sec`，默认 60
  - `const defaultFailureThreshold = 3`、`const defaultSlowModeIntervalSec = 60`（`config.go`）

- [ ] **Step 1: 写失败的测试**

`TestLoadConfig_SlowMode`（`config_test.go`），照 `TestLoadConfig_ProgressIntervalSec` 的写法：

| 配置文件里写的 | 期望 |
|---|---|
| 都不写 | `FailureThreshold == 3`，`SlowModeIntervalSec == 60` |
| `failure_threshold: 5`、`slow_mode_interval_sec: 120` | 5 和 120 |
| `failure_threshold: -1` | 报错，错误信息含 `failure_threshold` |
| `slow_mode_interval_sec: -1` | 报错，错误信息含 `slow_mode_interval_sec` |
| `slow_mode_interval_sec: .nan` | 报错，错误信息含 `slow_mode_interval_sec` |

`TestPrintConfigNamesTheSlowModeSettings`（`config_test.go`），照 `TestPrintConfigNamesTheTimeouts` 的写法：`printConfig` 的输出含 `"\n    failure_threshold: 3\n"` 和 `"\n    slow_mode_interval_sec: 60\n"`。

- [ ] **Step 2: 跑测试，确认失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run 'TestLoadConfig_SlowMode|TestPrintConfigNamesTheSlowModeSettings' -count=1 .`
Expected: 编译不过（字段不存在）。

- [ ] **Step 3: 实现**

- `config.go`：加两个字段和两个常量。字段注释写明：不经 `LoadConfig` 直接构造的 `Config` 里 `FailureThreshold` 是 0，表示不启用慢速模式。
- `LoadConfig`：`FailureThreshold` 不写或写 0 取 3，负数报错。`SlowModeIntervalSec` 照 `progress_interval_sec` 的那一段写：不写或写 0 取 60，负数、NaN、无穷大报错。
- `printConfig`：在 `inflight_threshold_sec` 那行后面加两行，用 `%d` 和 `%g`。

- [ ] **Step 4: 跑测试，确认通过**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run 'TestLoadConfig|TestPrintConfig' -count=1 .`
Expected: 全部通过。

- [ ] **Step 5: 提交**

```bash
git add config.go main.go config_test.go
git commit -m "feat(config): add failure_threshold and slow_mode_interval_sec"
```

---

### Task 3: `slowmode.go`

**Files:**
- Create: `slowmode.go`
- Create: `slowmode_test.go`

**Interfaces:**
- Consumes: Task 2 的 `Config.FailureThreshold`、`Config.SlowModeIntervalSec`、`defaultSlowModeIntervalSec`；已有的 `extractHTTPStatusCode`、`extractS3Code`、`secondsFromConfig`、`fakeS3Err`（测试）。
- Produces（Task 4–8 依赖）：
  - `type NodeStatus struct { OK, Total int }`：没被隔离的节点数和节点总数
  - `func newNodeStatus(endpoints []string) *nodeStatus`
  - `func (n *nodeStatus) enter(idx int) bool`：节点 `idx` 上处于慢速模式的 worker 多了一个；节点刚好因此被隔离时返回 true
  - `func (n *nodeStatus) leave(idx int) bool`：少了一个；节点刚好因此恢复时返回 true
  - `func (n *nodeStatus) Counts() NodeStatus`
  - `func newSlowMode(cfg *Config, nodes *nodeStatus, workerIdx int, worker string) *slowMode`：`cfg.FailureThreshold <= 0` 时返回 nil；`nodes` 可以是 nil（不记录节点状态）；节点的编号是 `workerIdx % len(cfg.Endpoints)`
  - `func (s *slowMode) failed(last error)`、`func (s *slowMode) succeeded()`、`func (s *slowMode) wait()`：在 nil 上调用什么都不做
  - `func slowModeErr(err error) error`：404 返回 nil，其余原样返回
  - `func errorSummary(err error) string`
  - 测试辅助 `captureLogs(t *testing.T) *bytes.Buffer`：把 `log` 包的输出接到一个缓冲区，测试结束时恢复

- [ ] **Step 1: 写失败的测试**（都在 `slowmode_test.go`）

`TestSlowModeWaitsOnlyOnceItHasFailedEnoughInARow`：`slowMode{threshold: 3, interval: 100ms}`。前两次 `failed` 之后 `wait` 都不到 100ms；第三次之后 `wait` 不少于 100ms。

`TestSlowModeOneSuccessEndsIt`：失败 3 次后 `succeeded()`，`wait` 不到 100ms；再失败 2 次，`wait` 仍不到 100ms；第 3 次之后不少于 100ms。

`TestNewSlowModeIsOffWithoutAThreshold`：`newSlowMode(&Config{}, nodes, 0, "check-0")` 返回 nil；在 nil 上调用 `failed`、`succeeded`、`wait` 不 panic。`newSlowMode(&Config{FailureThreshold: 3, Endpoints: []string{"a", "b", "c"}}, nodes, 4, "check-4")` 的 `nodeIdx == 1`。

`TestSlowModeLogsTheNodeWhenItIsIsolatedAndWhenItRecovers`：节点表是 `[]string{"10.0.0.5:9000"}`，两个 worker `check-0`、`check-7` 都在节点 0 上。

```go
if got := nodes.Counts(); got != (NodeStatus{OK: 1, Total: 1}) { /* 一开始是正常的 */ }
// check-0 失败 3 次
wantIsolated := "node 10.0.0.5:9000 isolated: worker check-0 failed 3 times in a row (last error: 503 ServiceUnavailable)"
if n := strings.Count(logs.String(), wantIsolated); n != 1 { /* 隔离时记一行 */ }
if got := nodes.Counts(); got != (NodeStatus{OK: 0, Total: 1}) { /* 被隔离 */ }
// check-7 也失败 3 次
if strings.Count(logs.String(), " isolated: ") != 1 { /* 同一个节点不再记第二行 */ }
// check-0 成功一次
if strings.Contains(logs.String(), "recovered") { /* check-7 还在慢速模式，节点没有恢复 */ }
// check-7 成功一次
wantRecovered := "node 10.0.0.5:9000 recovered: worker check-7 succeeded"
if n := strings.Count(logs.String(), wantRecovered); n != 1 { /* 恢复时记一行 */ }
if got := nodes.Counts(); got != (NodeStatus{OK: 1, Total: 1}) { /* 正常 */ }
```

`TestNodeStatusCountsEachNodeOnItsOwn`：三个节点。`enter(1)` 两次后 `Counts()` 是 `{2, 3}`；`leave(1)` 一次仍是 `{2, 3}`；再一次是 `{3, 3}`。

`TestNodeStatusLogsOnceWhenWorkersOnOneNodeEnterTogether`：8 个 goroutine 各调一次 `enter(0)`，得到 true 的个数必须是 1；然后各调一次 `leave(0)`，得到 true 的个数也必须是 1。

`TestSlowModeErrPassesEverythingButA404`：

| 传入 | 期望返回 |
|---|---|
| nil | nil |
| `fakeS3Err(404, "NoSuchKey", "", "")` | nil |
| `fakeS3Err(503, "SlowDown", "", "")` | 原来的错误 |
| `context.DeadlineExceeded` | 原来的错误 |
| `errors.New("dial tcp 10.0.0.5:9000: connect: connection refused")` | 原来的错误 |

`TestErrorSummaryNamesTheStatusOrTheText`：`fakeS3Err(503, "ServiceUnavailable", "", "")` 得到 `"503 ServiceUnavailable"`；`errors.New("dial tcp 10.0.0.5:9000: connect: connection refused")` 得到它自己的文字。

- [ ] **Step 2: 跑测试，确认失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run 'TestSlowMode|TestNodeStatus|TestNewSlowMode|TestErrorSummary' -count=1 .`
Expected: 编译不过（类型和函数不存在）。

- [ ] **Step 3: 实现 `slowmode.go`**

- `nodeStatus`：每个节点一个 `atomic.Int64`。`enter` 是 `Add(1) == 1`，`leave` 是 `Add(-1) == 0`。
- `slowMode` 的字段：`threshold`、`interval`、`nodes`、`nodeIdx`、`worker`、`fails`、`inSlow`。只有这个 worker 自己读写它们。
- `failed`：`fails` 加 1；还没进入慢速模式且 `fails` 到了 `threshold`，就置 `inSlow`，并在 `nodes.enter(nodeIdx)` 返回 true 时用 `log.Printf` 记隔离那一行。`interval` 取 `secondsFromConfig(cfg.SlowModeIntervalSec, defaultSlowModeIntervalSec)`。
- `succeeded`：`fails` 清零；如果原来在慢速模式，清掉 `inSlow`，并在 `nodes.leave(nodeIdx)` 返回 true 时记恢复那一行。
- `wait`：`fails >= threshold` 时 `time.Sleep(interval)`。
- `slowModeErr`：`extractHTTPStatusCode(err) == http.StatusNotFound` 时返回 nil。
- `errorSummary`：有 HTTP 状态码时是 `"<状态码> <S3 错误码>"`，没有时是 `err.Error()`。

- [ ] **Step 4: 跑测试，确认通过**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race -run 'TestSlowMode|TestNodeStatus|TestNewSlowMode|TestErrorSummary' -count=1 .`
Expected: 全部通过。

- [ ] **Step 5: 提交**

```bash
git add slowmode.go slowmode_test.go
git commit -m "feat(slowmode): count a worker's failures in a row and its node's slow workers"
```

---

### Task 4: 进度行的 `nodes_ok`

**Files:**
- Modify: `progress.go`（`ProgressPrinter`、`Print`）
- Test: `progress_test.go`

**Interfaces:**
- Consumes: Task 3 的 `NodeStatus`。
- Produces（Task 8 依赖）：`func (p *ProgressPrinter) SetNodeStatusProvider(fn func() NodeStatus)`。不设时进度行里没有 `nodes_ok`。

- [ ] **Step 1: 写失败的测试**

`TestProgressLineNamesTheNodesThatAreNotIsolated`（`progress_test.go`），照 `TestProgressPrinterNamesTheQueuesWorkWaitsIn` 的写法。提供方返回 `NodeStatus{OK: 2, Total: 3}`。

```go
// 扫描模式：字段在各个 _active= 之后、q= 之前
requireFields(t, line, []string{" check_active=0/2 nodes_ok=2/3 q=pfx:0 obj:0"}, nil)
// -check-file 模式
requireFields(t, line, []string{" check_active=0/2 nodes_ok=2/3 q=obj:0"}, nil)
// 不设提供方
requireFields(t, line, nil, []string{"nodes_ok="})
```

- [ ] **Step 2: 跑测试，确认失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run 'TestProgressLineNamesTheNodesThatAreNotIsolated' -count=1 .`
Expected: 编译不过（`SetNodeStatusProvider` 不存在）。

- [ ] **Step 3: 实现**

`ProgressPrinter` 加一个字段 `nodes func() NodeStatus` 和 `SetNodeStatusProvider`。`Print` 在写完各个 worker 池的 `_active=` 之后、写 `q=` 之前，设了提供方就写 `" nodes_ok=%d/%d"`。`Print` 的注释里补上这个字段的意思：没被隔离的节点数和节点总数，不写地址。

- [ ] **Step 4: 跑测试，确认通过**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race -run 'TestProgress' -count=1 .`
Expected: 全部通过。

- [ ] **Step 5: 提交**

```bash
git add progress.go progress_test.go
git commit -m "feat(progress): print nodes_ok=<not isolated>/<total> on the progress line"
```

---

### Task 5: 检查 worker 的慢速模式

**Files:**
- Modify: `checker.go`（`Handle` 的三处失败返回）
- Modify: `slowmode.go`（新函数 `runWorker`）
- Modify: `main.go`（`run` 里检查 worker 的循环）
- Test: `slowmode_test.go`

**Interfaces:**
- Consumes: Task 3 的 `slowMode`、`slowModeErr`。
- Produces（Task 8 依赖）：
  - `func (c *Checker) Handle(task VerifyTask) error`：任务因请求出错写进了 `check_failed.txt` 或 `mp_check_failed.txt` 时返回 `slowModeErr(err)`，其余情况返回 nil
  - `func runWorker[T any](ch <-chan T, handle func(T) error, busy *workerPool, i int, slow *slowMode)`（放在 `slowmode.go`，检查 worker 和备份 worker 共用）：循环到 `ch` 关闭为止。每一圈先 `slow.wait()`，再取任务，取到后在 `busy.begin(i)` 和 `busy.end(i)` 之间调 `handle(task)`；返回的 error 不是 nil 就 `slow.failed(err)`，否则 `slow.succeeded()`。`busy`、`slow` 都可以是 nil。

- [ ] **Step 1: 写失败的测试**（都在 `slowmode_test.go`）

先写测试替身的公共部分，Task 6、Task 7 也用它：

```go
// callLog 是下面几个测试替身共用的部分：记下每个请求到达的时刻，并按顺序交出脚本里的出错。
type callLog struct {
	errs  []error // 每个请求一个，按顺序；nil 表示不出错，用完之后也不再出错
	mu    sync.Mutex
	times []time.Time
}
```

在它上面给要记时刻的方法各写一个薄包装（本任务是在 `RangeGetAt` 上），「记时刻、按脚本出错」的逻辑只写一份。再写一个辅助函数 `gapsBetween(times []time.Time, interval time.Duration) []string`：相邻两次请求的间隔不到 `interval` 记 `"short"`，否则记 `"wait"`。

`TestCheckerHandleReturnsOnlyTheErrorThatPutsTheWorkerInSlowMode`（照 `checker_test.go:143-160` 的写法建 `Output` 和任务）：

| `FakeS3` 的设置 | `Handle` 返回 | 结果文件 |
|---|---|---|
| `Err: fakeS3Err(503, "SlowDown", "", "")` | 不是 nil | 对象在 `check_failed.txt` |
| `Err: fakeS3Err(404, "NoSuchKey", "", "")` | nil | 对象仍在 `check_failed.txt` |
| 正常 | nil | 对象不在 `check_failed.txt` |

`TestRunCheckWorkerSlowsDownAfterFailuresInARow`：5 个普通对象，每个 GET 都返回 503，`slowMode{threshold: 3, interval: 100ms}`。

```go
// wantShort: 相邻两次请求的间隔小于 interval；wantWait: 不少于 interval
want := []string{"short", "short", "wait", "wait"}
```

`TestRunCheckWorkerOneSuccessEndsTheSlowMode`：`errs` 是 503、503、503，之后都是 nil。5 个对象。期望的间隔是 `short, short, wait, short`，并且 `stats.Snapshot().OkObjects == 2`。

`TestRunCheckWorkerA404RestartsTheFailureStreak`：`errs` 是 503、503、404、503、503。5 个对象，4 个间隔都是 `short`。

`TestRunCheckWorkerCountsAFailedMultipartObjectOnce`：4 个多段对象，`Offsets` 是 `[]int64{0, 5}`，`Size` 是 10；每个 GET 都返回 503。第一段读失败，这个对象就定了，所以每个对象只发 1 个请求，一共 4 个请求、3 个间隔，期望是 `short, short, wait`。它钉的是：多段对象的分段检查失败（写进 `mp_check_failed.txt` 的那条路）同样计入连续失败。

「等待中的 worker 在进度行里不算忙」这一条不在单元测试里钉，由 Task 8 的 `TestRunCheckFileEndsWhileItsWorkerIsInSlowMode` 对着完整的 `run()` 钉。

- [ ] **Step 2: 跑测试，确认失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run 'TestCheckerHandleReturnsOnly|TestRunCheckWorker' -count=1 .`
Expected: 编译不过（`Handle` 没有返回值、`runWorker` 不存在）。

- [ ] **Step 3: 实现**

- `Checker.Handle` 加返回值 `error`，类型注释里写明返回值的含义。三处写失败文件的地方（`-check-file` 的 HEAD 失败两处、探测失败 `probeFailed` 一处）改成 `return slowModeErr(err)`，其余返回 `nil`。开头的 `defer c.journal.Terminal(…)` 不动。
- 在 `slowmode.go` 新增 `runWorker`。循环用 `for { slow.wait(); task, ok := <-ch; if !ok { return } … }`，不要写成 `for range ch`，这样等待发生在取任务之前。
- `main.go` 的 `run`：检查 worker 的循环体换成调用 `runWorker(objCh, c.Handle, checkBusy, i, nil)`。建 `Checker` 和设置 journal 的几行留在原处。

- [ ] **Step 4: 跑测试，确认通过**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race -run 'TestChecker|TestRunCheck|TestRunScan|TestJournal' -count=1 .`
Expected: 全部通过。

- [ ] **Step 5: 提交**

```bash
git add checker.go slowmode.go main.go slowmode_test.go
git commit -m "feat(check): slow down a check worker that keeps failing"
```

---

### Task 6: 备份 worker 的慢速模式

**Files:**
- Modify: `backup.go`（`Handle`、`backup`、`fail`）
- Modify: `main.go`（`runBackup` 里备份 worker 的循环）
- Test: `slowmode_test.go`

**Interfaces:**
- Consumes: Task 3 的 `slowMode`、`slowModeErr`；Task 5 的 `runWorker` 和测试替身的公共部分 `callLog`、`gapsBetween`。
- Produces（Task 8 依赖）：
  - `func (c *BackupChecker) Handle(task BackupTask) error`
  - 备份 worker 的循环调用 `runWorker(ch, c.Handle, busy, i, slow)`，不再另写一个循环函数

- [ ] **Step 1: 写失败的测试**（都在 `slowmode_test.go`）

`TestBackupCheckerHandleReturnsOnlyTheErrorThatPutsTheWorkerInSlowMode`（用 `backup_test.go` 的 `newBackupTestEnv` 建 `BackupChecker`，用 `readBackupFile` 读结果文件）：

| 情况 | `Handle` 返回 | 结果文件 |
|---|---|---|
| HEAD 返回 503（`HeadErr`） | 不是 nil | 行在 `backup_failed.txt` |
| HEAD 返回 404 | nil | 行仍在 `backup_failed.txt` |
| HEAD 的 ETag 和行里的不一样 | nil | 行在 `mismatch.txt` |
| 中转后的 ETag 和源的不一样（`Heads` 里给一个和内容对不上的 ETag） | nil | 行在 `backup_failed.txt` |

`TestRunBackupWorkerSlowsDownAfterFailuresInARow`：5 个任务，`HeadErr` 是 503，`slowMode{threshold: 3, interval: 100ms}`。在 `HeadObject` 上记时刻，期望的间隔是 `short, short, wait, wait`。

`TestRunBackupWorkerOneSuccessEndsTheSlowMode`：用 `callLog` 加一个在 `HeadObject` 上记时刻、按脚本出错的薄包装，脚本是 503、503、503，之后都成功。5 个任务，期望的间隔是 `short, short, wait, short`。

- [ ] **Step 2: 跑测试，确认失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run 'TestBackupCheckerHandleReturnsOnly|TestRunBackupWorker' -count=1 .`
Expected: 编译不过。

- [ ] **Step 3: 实现**

- `Handle` 加返回值 `error`：HEAD 失败时返回 `c.fail(task, "head", err)`；ETag 不一致返回 nil；其余返回 `c.backup(task, headETag, size)`。
- `backup` 加返回值 `error`：中转出错返回 `c.fail(task, "upload", err)`；备份后的 ETag 对不上时照常调 `c.fail(task, "etag", …)`，但返回 nil（它不是请求出错）；成功返回 nil。
- `fail` 加返回值 `error`，返回 `slowModeErr(err)`。
- `main.go` 的 `runBackup`：备份 worker 的循环体换成调用 `runWorker(ch, c.Handle, backupBusy, i, nil)`，`slow` 先传 nil。

- [ ] **Step 4: 跑测试，确认通过**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race -run 'TestBackup|TestRunBackup' -count=1 .`
Expected: 全部通过。

- [ ] **Step 5: 提交**

```bash
git add backup.go main.go slowmode_test.go
git commit -m "feat(backup): slow down a backup worker that keeps failing"
```

---

### Task 7: 列举 worker 的慢速模式

**Files:**
- Modify: `lister.go`（`Lister` 的字段、`SetNodeStatus`、`Run`、`processPrefix`）
- Test: `slowmode_test.go`

**Interfaces:**
- Consumes: Task 3 的 `slowMode`、`slowModeErr`、`nodeStatus`。
- Produces（Task 8 依赖）：
  - `func (l *Lister) SetNodeStatus(nodes *nodeStatus)`：在列举 worker 启动之前调用
  - `func (l *Lister) processPrefix(prefix, initialMarker string, objCh chan<- VerifyTask, s3 S3API) error`：LIST 出错时返回 `slowModeErr(err)`，其余返回 nil
  - `Lister.Run` 的签名不变

- [ ] **Step 1: 写失败的测试**（都在 `slowmode_test.go`）

替身：用 Task 5 的 `callLog` 加一个在 `ListPage` 上记时刻、按脚本出错的薄包装。脚本里的 nil 表示返回空的一页。

辅助函数 `runOneListWorker(t, cfg, s3 S3API, prefixes int) *Lister`：建 `Queue`、`Output`、`Stats`、`Lister`，`Seed` 那么多个前缀，用一个 worker 跑 `Run`，等它结束，返回 `Lister`（测试用它拿输出目录）。

`TestListerRunSlowsDownAfterFailedListingsInARow`：6 个前缀，`errs` 是 503、503、503、503，之后都是 nil，`Config{FailureThreshold: 3, SlowModeIntervalSec: 0.1}`。期望的间隔是 `short, short, wait, wait, short`。

`TestListerRunA404RestartsTheFailureStreak`：5 个前缀，`errs` 是 503、503、404、503、503。4 个间隔都是 `short`；`out.Close()` 之后 `list_failed.txt` 有 5 行。

- [ ] **Step 2: 跑测试，确认失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run 'TestListerRunSlowsDown|TestListerRunA404' -count=1 .`
Expected: 失败：现在没有等待，第 4 个间隔是 `short`。

- [ ] **Step 3: 实现**

- `Lister` 加字段 `nodes *nodeStatus` 和 `SetNodeStatus`（照 `SetJournal` 的写法）。
- `processPrefix` 加返回值 `error`：`recordListFailure` 之后 `return slowModeErr(err)`；另外两处 `return` 改成 `return nil`。
- `Run`：开头 `slow := newSlowMode(l.cfg, l.nodes, workerIdx, fmt.Sprintf("list-%d", workerIdx))`。每一圈在 `l.queue.Pop` 之前 `slow.wait()`；`processPrefix` 返回的 error 不是 nil 就 `slow.failed(err)`，否则 `slow.succeeded()`。
- 不经 `LoadConfig` 构造的 `Config` 里 `FailureThreshold` 是 0，`newSlowMode` 返回 nil，所以已有的测试行为不变。

- [ ] **Step 4: 跑测试，确认通过**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race -run 'TestLister|TestJournal|TestRun' -count=1 .`
Expected: 全部通过。

- [ ] **Step 5: 提交**

```bash
git add lister.go slowmode_test.go
git commit -m "feat(list): slow down a list worker that keeps failing"
```

---

### Task 8: 接进 `run()` 和 `runBackup()`

**Files:**
- Modify: `main.go`（`run`、`runBackup`）
- Test: `slowmode_test.go`、`main_journal_test.go`（`fakeListS3` 加一个开关）、`main_backup_test.go`（`fakeBackupS3Server` 加一个开关）

**Interfaces:**
- Consumes: Task 3–7 的全部接口。
- Produces: 运行中的三种 worker 都带慢速模式；进度行有 `nodes_ok=`。

- [ ] **Step 1: 给两个假服务器各加一个开关**

- `fakeListS3`（`main_journal_test.go`）加字段 `failList func(prefix string) bool`。处理 LIST 时它返回 true，就回 507 和 `<Error><Code>InsufficientStorage</Code><Message>node is bad</Message></Error>`（507 不在 aws SDK 自己重试的状态码里）。
- `fakeBackupS3Server`（`main_backup_test.go`）加字段 `headStatus int`。不为 0 时，对每个对象的 HEAD 都回这个状态码。

- [ ] **Step 2: 写两个失败的测试**（都在 `slowmode_test.go`）

`TestRunScanReportsTheIsolatedNode`：

- `fakeListS3`，`failList` 让以 `bad/` 开头的前缀失败；`good/` 和 `good/2` 两个前缀各返回空的一页（`pageXML(nil)`）。
- `-resume-list` 的输入文件是 6 行，按顺序：`bad/1`、`bad/2`、`bad/3`、`bad/4`、`good/`、`good/2`。
- 用 `progressGate` 当 `run()` 的 stdout，照 `TestRunScanProgressLineCountsAListerHeldOnAList` 的写法：扣住 `good/2` 的 LIST（`f.holdLIST("good/2", gate.Released)`），`gate.releaseOn("nodes_ok=1/1")`。运行会一直停到打出「节点已恢复」的进度行为止。
- `Config`：一个节点（就是这个假服务器），`ListConcurrency: 1`，`IsCheck: false`，`FailureThreshold: 3`，`SlowModeIntervalSec: 0.2`，`ProgressIntervalSec: 0.01`。
- `log` 的输出用 `captureLogs` 接住。

断言：

```go
// gate.HeldLine()：含 "nodes_ok=1/1"（节点恢复之后打出来的那一行）
// gate.String() 里含 "[progress]" 的行：至少一行含 "nodes_ok=0/1"（被隔离期间）；没有一行含节点地址 host(f)
// run.log：先有 "node <地址> isolated: worker list-0 failed 3 times in a row (last error: 507 InsufficientStorage)"，
//          后有 "node <地址> recovered: worker list-0 succeeded"
// 汇总：list_failed: 4
assertProgressEnded(t, gate)
```

`TestRunCheckFileEndsWhileItsWorkerIsInSlowMode`：

- `fakeBackupS3Server`，`headStatus: 507`。输入文件 5 行，形如 `srcbucket\x1fk1\x1f0123456789abcdef0123456789abcdef`。
- `Config`：一个节点，`IsCheck: true`，`CheckConcurrency: 1`，`FailureThreshold: 3`，`SlowModeIntervalSec: 0.2`，`ProgressIntervalSec: 0.01`。
- `run()` 放在 goroutine 里跑，用 `waitClosed(t, done, "the run to end")` 等它结束。

断言：

```go
// 运行结束了（否则上一行就超时失败）
// 有一行进度输出同时含 "nodes_ok=0/1" 和 "check_active=0/1"（等待中的 worker 不算忙）
// run.log 有 "node <地址> isolated: worker check-0 failed 3 times in a row"，没有 "recovered"
// 汇总：check_failed: 5
```

- [ ] **Step 3: 跑测试，确认失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run 'TestRunScanReportsTheIsolatedNode|TestRunCheckFileEndsWhileItsWorkerIsInSlowMode' -count=1 .`
Expected: 都失败：进度行里没有 `nodes_ok`，run.log 里没有 `isolated`，运行中没有等待。

- [ ] **Step 4: 实现**

`run()`（预检通过之后）：

```go
nodes := newNodeStatus(cfg.Endpoints)
printer.SetNodeStatusProvider(nodes.Counts)
lister.SetNodeStatus(nodes) // 在启动列举 worker 之前
```

检查 worker 调用 `runWorker(objCh, c.Handle, checkBusy, i, slow)`，其中 `slow` 是 `newSlowMode(cfg, nodes, i+cfg.ListConcurrency, fmt.Sprintf("check-%d", i))`。

`runBackup()`：同样建 `nodes`、设提供方；备份 worker 的 `slow` 是 `newSlowMode(cfg, nodes, i, fmt.Sprintf("backup-%d", i))`。

- [ ] **Step 5: 跑全量测试，确认通过**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go vet ./... && /Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race -count=1 ./...`
Expected: 全部通过。

- [ ] **Step 6: 提交**

```bash
git add main.go slowmode_test.go main_journal_test.go main_backup_test.go
git commit -m "feat(run): wire slow mode and the node status into the runs"
```

---

### Task 9: 文档

**Files:**
- Modify: `AGENTS.md`、`README.md`、`config.yaml`、`requirement.md`

**Interfaces:** 无。

- [ ] **Step 1: 改 `AGENTS.md`**

- 模块表：删 `nodepool.go`、`noderecovery.go` 两行，加一行 `slowmode.go`（`slowMode`、`nodeStatus`、`slowModeErr`）；改 `main.go`、`s3client.go`、`lister.go`、`checker.go`、`backup.go`、`progress.go`、`config.go` 这几行里提到换节点的地方。
- 不变量 10 整条重写，标题改成「worker 绑定节点与慢速模式」，内容是 spec §4.2–4.5 的规则：怎么绑定、两个配置项、什么算失败（404 除外）、隔离状态怎么判定、日志两行、`nodes_ok`、所有节点都被隔离时的表现。把本计划的测试名列进去。
- 配置表：删 `node_isolate_threshold`、`node_recover_probe_interval` 两行，加 `failure_threshold`、`slow_mode_interval_sec` 两行（默认值、0 取默认、负数报错、含义）。
- 不变量 28：删掉「节点故障 `rebuildOn` 换了客户端之后再包一遍」这一句和测试名 `TestS3ClientRequestTracingSurvivesRebind`；进度行的字段说明里加上 `nodes_ok=<正常数>/<总数>`。
- 其余各处：`grep -n '隔离\|换节点\|failover\|节点故障\|node_isolate\|node_recover\|NodePool\|rebuildOn\|isNodeFaultErr' AGENTS.md`，逐行改成新的说法。

- [ ] **Step 2: 改 `README.md`、`config.yaml`、`requirement.md`**

- `README.md`：示例配置里的两行（第 78–79 行）和配置表里的两行（第 109–110 行）换成两个新配置项；第 189 行去掉「节点故障轮询」的说法；进度行的说明里加上 `nodes_ok`。
- `config.yaml`：第 55–66 行（两段注释和两个配置项）换成：

```yaml
# 同一个 worker 连续失败多少次后进入慢速模式：之后每做一个对象（或一个目录）之前先等
# slow_mode_interval_sec 秒，成功一次就恢复正常速度。404 不算失败（对象已经不在了）。
# 不配或 0 用默认 3，负值报错。
failure_threshold: 3

# 慢速模式下每做一项之前等多少秒。不配或 0 用默认 60，负值报错。
slow_mode_interval_sec: 60
```

- `requirement.md`：「其他」第 1 条改成新的做法（绑定节点、失败不重试、慢速模式、隔离状态显示在进度行、地址在 run.log）；第 7 条里的「节点故障告警」改成「节点隔离和恢复的记录」。

- [ ] **Step 3: 验证**

Run: `grep -n 'node_isolate\|node_recover' AGENTS.md README.md config.yaml requirement.md`
Expected: 没有输出（`docs/superpowers/` 下的历史文档不改）。

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -count=1 .`
Expected: 通过。

- [ ] **Step 4: 提交**

```bash
git add AGENTS.md README.md config.yaml requirement.md
git commit -m "docs: describe bound workers and slow mode"
```

---

### Task 10: 本地实跑

Task 8 的两个测试已经对着真实的 HTTP 服务器走完了整条链路。这一步多做的是：用真实的二进制、真实的配置文件和本地 minio 跑一遍，确认 run.log 和进度行在真实运行里的样子。发现的问题写回对应的测试，不单独留脚本。

- [ ] **Step 1: 准备**

- 按 `AGENTS.md` §7.1 的做法另起一个干净的 minio（新端口、新的数据目录，放在 `/tmp/` 下），不要动本机已有的 minio 进程。
- 写一个临时的 TCP 中转程序（`/tmp/cct-relay/main.go`，`go run` 运行），监听另一个端口，把连接原样转给 minio。它在工具看来是第二个节点，可以随时杀掉、重启。
- 配置：`endpoints` 是 minio 和中转两个地址，`list_concurrency: 2`，`check_concurrency: 4`，`progress_interval_sec: 1`，`slow_mode_interval_sec: 2`，输出目录在 `/tmp/` 下。

- [ ] **Step 2: 跑并观察**

1. 造足够扫一阵的数据，启动工具。
2. 运行中杀掉中转进程。期望：进度行出现 `nodes_ok=1/2`，run.log 出现 `node <中转地址> isolated: worker …`；绑在另一个节点上的 worker 照常工作。
3. 重新启动中转进程。期望：一分钟内 run.log 出现 `node <中转地址> recovered: …`，进度行回到 `nodes_ok=2/2`。
4. 运行结束，汇总里的 `list_failed`、`check_failed` 是停摆期间落进去的数量，用 `-resume-list`、`-check-file` 能补跑。

- [ ] **Step 3: 清理**

停掉自己起的 minio 和中转进程；`/tmp/` 下自己建的目录逐个 `rm -rf /tmp/<目录>`。

- [ ] **Step 4: 有改动就提交**

实跑中改了代码或测试的话，跑一遍全量测试后提交；没有改动就不用提交。
