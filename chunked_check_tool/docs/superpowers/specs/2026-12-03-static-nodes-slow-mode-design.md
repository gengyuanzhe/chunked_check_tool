# 节点故障处理：worker 绑定节点，连续失败后进入慢速模式 — 设计

日期: 2026-12-03
状态: 已批准（用户 2026-12-03："开始"、"做法一吧"）。标了「实现者的决定」的地方是写设计时补上的，用户没有逐条确认过，可以改。

## 1. 背景

chunked_check_tool 现在这样处理坏节点（`AGENTS.md` 不变量 10）：

- 所有 worker 共用一个节点池。
- 请求遇到节点故障（5xx、超时、连接错误）时，把故障记到这个节点上，换一个节点把同一个请求再发一次。
- 一个节点累计 3 次故障后被隔离，不再分给任何 worker。
- 后台每 60 秒探测一次被隔离的节点，连续 2 次成功就放回节点池。

delete_marker_cleanup_tool 的做法不同：

- 每个 worker 启动时绑定一个节点，整轮不换。
- 请求失败不重试，写失败文件。
- 同一个 worker 连续失败 3 次后进入慢速模式：每做一行之前等 60 秒，成功一次就恢复正常速度。

用户 2026-12-03 决定把 chunked_check_tool 改成后一种做法，没有说明原因。用户另外定了两件事：

- 404 不计入连续失败。
- 进度行里显示节点的隔离状态：只写正常数和总数，不写 IP；被隔离的节点的 IP 要能在日志里搜到。

## 2. 目标与非目标

目标：

- worker 绑定节点，整轮不换。请求失败不换节点重试。
- 连续失败的 worker 进入慢速模式。
- 进度行显示正常节点数和节点总数。节点被隔离、恢复时，run.log 里各有一行，带节点的 IP。
- 404 不计入连续失败。

非目标：

- 不改任何结果文件、失败文件的格式。
- 不改 journal 的记录方式和恢复入口。
- 不改启动前的预检（preflight）和各种超时。
- 不为「所有节点都被隔离」加特殊规则（见第 5 节）。
- 不做旧配置的兼容：配置项 `node_isolate_threshold` 和 `node_recover_probe_interval` 删掉，旧配置里残留的这两个键被忽略。
- 不改姊妹工具。

做错就算失败：

- 某个请求路径上还留着「换节点重试」。
- 404 被算进连续失败，或者别的失败被漏掉。
- 进度行里出现 IP。
- 节点被隔离或恢复时，run.log 里搜不到它的 IP。
- 删测试时，把某个保留下来的行为（例如读请求的超时）的唯一覆盖删掉了。

## 3. 方案比较

坏节点怎么处理：

| 方案 | 做法 | 结论 |
|---|---|---|
| A | worker 绑定节点，连续失败后进入慢速模式，也就是 cleanup 工具的做法 | **采用**（用户选定） |
| B | 只删掉换节点，不加慢速模式 | 不采用：坏节点上的 worker 每个请求都失败，会很快把队列里的目录写进 `list_failed.txt` |
| C | 保留换节点 | 不采用：不是用户要的 |

「隔离状态」怎么判定。worker 不再换节点以后，隔离不再是一个动作，只是一个状态，所以要定一个节点满足什么条件算被隔离：

| 方案 | 做法 | 结论 |
|---|---|---|
| 一 | 节点上有 worker 处在慢速模式，这个节点就算被隔离；这些 worker 都成功过一次，就算恢复 | **采用**（用户选定） |
| 二 | 保留现在的节点故障计数、隔离和后台恢复探测，只用来报告状态，不再据此换节点 | 不采用：要多保留接近 300 行代码和对应的测试，恢复时还要额外发探测请求 |

两种做法的差别记在这里，以后查得到。节点整个挂掉再恢复时，两者的表现一样。差别有四处：

1. 原因不在节点的失败。例如同一个 worker 连续遇到 3 个对象返回 403。做法一会把这个节点显示为隔离；做法二不会，因为它只把 5xx、超时、连接错误算作节点的故障。（2026-12-03 实现并实跑之后，用户把这一条改成了和做法二一样：只有节点出故障才算失败，4xx 不算，见 §4.3。）
2. 怎么判断恢复。做法一靠这个节点上的 worker 自己：它们各自最多等 60 秒后再试，都成功一次，节点就恢复。做法二靠后台每 60 秒一次的探测，连续 2 次成功才算恢复。
3. 失败怎么累计。做法一按 worker 算，同一个 worker 连续失败 3 次才算，成功一次就清零。做法二按节点算，节点上任何 worker 的失败都加在一起，满 3 次就算，中间成功过也不清零。
4. 代码量。做法一删掉约 400 行；做法二只删「换节点重试」的部分。

## 4. 设计

### 4.1 删掉的部分

- `nodepool.go` 和 `noderecovery.go` 整个删除。
- `s3client.go`：
  - `isNodeFaultErr` 和它用的字符串列表 `nodeFaultSigs`。
  - `S3Client` 的 `pool`、`nodeIdx` 两个字段，以及 `handleNodeFault`、`rebuild`、`rebuildOn`。
  - 7 处「出错就换节点再发一次」的重试：`ListPage`、`RangeGet`、`RangeGetAt`、`HeadObject`、`DownloadRange`、`PutObjectLocal`、`CreateMultipart`。`PutObjectLocal` 为了重试而重新打开本地文件的那部分一并删掉。
  - `ErrNodeDown`，如果没有别的地方用它。
- `config.go`：`NodeIsolateThreshold`、`NodeRecoverProbeInterval` 两个字段，它们的默认值和校验，配置快照里对应的行。
- `main.go`：`run` 和 `runBackup` 里创建节点池、启动恢复探测的调用。

### 4.2 worker 绑定节点

worker 编号是 `i` 的 worker 绑定 `endpoints[i % 节点数]`。这和现在启动时的分配相同，所以并发度不变时，每个 worker 一开始连的节点和现在一样。每个 worker 仍然有自己的一个客户端，和现在一样。

`uploadBackupList` 用的那个客户端绑定 `endpoints[check_concurrency % 节点数]`。

### 4.3 慢速模式

配置项，名字和默认值与 cleanup 工具相同，所以同一份配置文件两个工具都能用：

| 配置项 | 默认 | 说明 |
|---|---|---|
| `failure_threshold` | 3 | 连续失败多少次进入慢速模式。不配或 0 取默认值，负数启动报错 |
| `slow_mode_interval_sec` | 60 | 慢速模式下两次请求之间至少隔多少秒（上一项没有发请求时，下一项之前不等）。不配或 0 取默认值，负数启动报错 |

列举、检查、备份三种 worker 各记自己的连续失败次数。取下一项之前先看这个次数：达到 `failure_threshold` 就先等 `slow_mode_interval_sec`，再取。节点应答过的请求（成功，或任何 4xx）让次数清零。

检查 worker 会遇到不发请求就落定的对象：空对象，以及没有 offsets 的多段对象。这样的对象既不算失败，也不清零。上一项没有发请求时，取下一项之前不等：等待隔开的是请求，不是对象。所以这类对象全速通过，节点恢复后 worker 的下一个请求就能发现它。这两条是 2026-12-03 实现过程中补上的，最初的设计没有写到（当时的写法会把这类对象当成一次成功，节点没有恢复也记一行恢复）。

什么算一次失败：

- 列举 worker：这一页的 LIST 请求出错，写进了 `list_failed.txt`。
- 检查 worker：HEAD 或 GET 出错，写进了 `check_failed.txt` 或 `mp_check_failed.txt`。
- 备份 worker：HEAD 或中转出错，写进了 `backup_failed.txt`。
- 以上三种，只有节点出故障才算失败（用户 2026-12-03 定，和 cleanup 工具不同）：请求没有拿到 HTTP 应答（超时、连接被拒或被断开），或者应答是 5xx。拿到了 4xx 应答的不算：404（对象不在了）、403（没有权限）、400 这类说明节点活着、只是拒绝了这一个请求，照常写失败文件，并且和一次成功一样让次数清零。把 403 这类也算进去的话，一个前缀里连续 3 个被拒绝的对象就会让 worker 降到每个间隔一个请求，还会把一个正常的节点显示成被隔离。

以下情况不算失败（实现者的决定）：

- 备份时 ETag 终验不通过。它不是请求出错。
- 对象被改写，行进了 `mismatch.txt`。
- 输入文件的坏行，进了 `parse_failed.txt`。

另外三处也是实现者的决定：

- 等待放在「取下一项之前」，不在处理一项的过程中。所以在进度行里，等待中的 worker 显示为不忙，例如 `check_active=12/16`，而后面对象还在排队。
- 运行快结束时 worker 可能正在等。它等完这一次再退出，进程因此最多晚 `slow_mode_interval_sec` 结束。cleanup 工具也是这样。
- 慢速模式的判断区分失败的原因（2026-12-03 用户改定）：只有节点出故障才算，4xx 不算，见上面「什么算一次失败」。cleanup 工具不区分，除了对象不存在以外都算。

### 4.4 节点的隔离状态

每个节点记一个数：绑定在它上面、此刻处在慢速模式的 worker 有几个。大于 0 就是「被隔离」。

- worker 进入慢速模式时，这个数加 1。加到 1 时，说明这个节点刚刚被隔离，run.log 记一行。
- worker 离开慢速模式时（它成功了一次），这个数减 1。减到 0 时，说明这个节点恢复了，run.log 记一行。

run.log 里的两行（实现者的决定：措辞和格式）。和其他日志行一样带时间，可以用 `grep isolated run.log` 或者直接搜 IP 找到：

```
2026/12/03 15:02:11 node 10.0.0.5:9000 isolated: worker check-3 failed 3 times in a row (last error: 503 ServiceUnavailable)
2026/12/03 15:41:20 node 10.0.0.5:9000 recovered: worker check-7 succeeded
```

进度行里加一个字段 `nodes_ok=<正常数>/<总数>`（实现者的决定：字段名和位置）。总数是配置里的节点个数，正常数是没有被隔离的节点个数。位置在各个 worker 池的 `<name>_active=` 之后、`q=` 之前，四种运行模式都打，不写 IP：

```
2026/12/03 15:02:11 [progress] … check_active=14/16 list_active=6/8 nodes_ok=2/3 q=pfx:0 obj:596
```

没有绑定任何 worker 的节点不会被请求，始终算正常。例如只列举不检查的模式下，节点数多于 `list_concurrency` 时，排在后面的节点没有列举 worker。

现有的 `inflight` 行不变。它点名的是发出了请求还没返回的 worker，和慢速模式里的等待是两回事。

### 4.5 所有节点都被隔离时

没有特殊规则，和 cleanup 工具一致。进程不会卡死，也不会自己退出：

- 每个 worker 仍然每 `slow_mode_interval_sec` 取一项去试，失败的写进失败文件。默认并发下，每分钟约有 8 个目录写进 `list_failed.txt`，16 个对象写进 `check_failed.txt`。
- 任何一个节点恢复后，它上面的 worker 下一次尝试成功，马上恢复全速。
- 节点一直不恢复时，队列里的目录按这个速度逐个写进 `list_failed.txt`，直到队列空了，进程正常结束，之后用 `-resume-list` 补跑这些目录。
- 停摆时间长的话，可以杀掉进程，等集群恢复后用 `-resume-journal` 续跑，这样停摆期间没有目录落进 `list_failed.txt`。代价是回到最近一份 journal 快照，最多重做一个 `journal_checkpoint_interval_sec` 的工作量。

### 4.6 测试

删掉的测试，删之前逐个确认它只测换节点：

- `nodepool_test.go`（8 个）和 `noderecovery_test.go`（6 个）两个文件整体删除。
- `TestIsNodeFaultErr`、`TestS3ClientFailoverIsolateAfterThreshold`、`TestS3ClientTransientFaultRetriesOnOtherNode`、`TestS3ClientTransientFaultSingleNodeSameNode`、`TestS3ClientPutObjectLocalNodeFaultReopen`、`TestS3ClientRequestTracingSurvivesRebind`、`TestLoadConfig_NodeIsolateThreshold`。

保留、要改的测试：

- `TestListPageTimesOutOnANodeThatNeverAnswers`、`TestHeadAndRangeGetTimeOutOnANodeThatNeverAnswers`：留下「对不应答的节点，请求到超时报错」的断言，去掉「换到另一个节点后成功」的部分。
- 调用了 `NewS3Client`、`newWorker`、`NewNodePool` 的测试，跟着函数签名改。

新增的测试：

- 两个配置项的默认值和非法值。
- 三种 worker 各一个：连续失败达到次数后，取下一项之前会等；成功一次之后不再等。
- 404 不计入连续失败。
- 节点状态：第一个 worker 进入慢速模式时 run.log 有一行带 IP 的隔离记录；最后一个离开时有一行恢复记录；进度行有 `nodes_ok=`，而且不含 IP。

### 4.7 文档

`chunked_check_tool/AGENTS.md`：

- 不变量 10 整条重写成这份设计的规则。
- 模块表删掉 `nodepool.go`、`noderecovery.go` 两行，改 `main.go`、`s3client.go`、`config.go`、`progress.go` 的说明。
- 配置表删掉两个旧配置项，加上两个新配置项。
- 其他提到换节点、隔离、恢复探测的句子跟着改，包括不变量 28 里「换节点之后重新上报在途请求」的那句，以及各处引用的测试名。

根目录的 `AGENTS.md` 不涉及。

## 5. 留给实现的人

- 慢速模式的计数、节点状态的计数放在哪个类型里，叫什么名字。
- 进度行怎么拿到节点状态（现在行尾的 `q=` 是通过一个回调拿的，可以照做）。
- 测试里怎么搭「一直失败」和「先失败后成功」的假服务器，以及怎么让等待缩短到测试能接受的长度。
