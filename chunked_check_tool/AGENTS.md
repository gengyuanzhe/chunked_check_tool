# AGENTS.md — chunked_check_tool

本文件面向在本仓库工作的 AI 代理（和人类工程师），说明项目意图、模块边界、关键不变量与已知遗留项。改动前请先读完本文件对应章节。

## 1. 项目意图

### 1.1 故障背景（最重要的前提，所有后续设计都基于此）

自研 S3 存储系统存在 BUG：PUT 请求处理未正确解析 `X-Amz-Content-Sha256` header，因此**未识别** aws-chunked transfer-encoding，把以下三类 streaming 上传的**分帧格式 + trailer + 签名**全部当作原始 body 字节流落盘：

- `STREAMING-AWS4-HMAC-SHA256-PAYLOAD` —— 每段格式 `<hexlen>;chunk-signature=<64hex>\r\n<data>\r\n`
- `STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER` —— 段格式同上，末尾追加 `0\r\n<x-amz-checksum-**:...>\r\nx-amz-trailer-signature:...\r\n\r\n`
- `STREAMING-UNSIGNED-PAYLOAD-TRAILER` —— 段格式简化为 `<hexlen>\r\n<data>\r\n`（无 chunk-signature），末尾追加 `0\r\nx-amz-checksum-**:...\r\n\r\n`（校验和值和 `\r\n\r\n` 之间可以有一个 `\n`，见下面第 5 条）

例如 `"hello world"` 走 unsigned-trailer 上传，落盘的实际字节是：
```
b\r\nhello world\r\n0\r\nx-amz-checksum-sha256:<base64>\r\n\r\n
```
而非 11 字节的 `hello world`。

**关键推论**（直接决定校验逻辑）：

1. **ETag 是物理字节的 MD5**：存储侧根本没意识到是 aws-chunked，按普通对象计算 MD5。因此 LIST 返回的 ETag 反映**实际落盘字节**，而非用户上传的逻辑 payload。
2. **Size 是物理存储大小**：LIST 返回的 Size 含分帧/trailer 字节数，大于逻辑 payload。
3. **多段对象的 ETag 在 mode=1 下携带物理 part 边界**：`internal-list-mp-offset: true` 让服务端把多段 ETag 改写为 `<md5>-<partcnt>-<off0>|<off1>|...`，其中 `off_i` 是**物理字节偏移**（每段 part 的起始物理偏移），不是逻辑 payload 偏移。配合 Size（物理大小）可推出每段 `[off_i, off_{i+1})` 或末段 `[off_{N-1}, Size)` 的物理边界。
4. **损坏的概率性**：BUG 不是确定性触发——同一个客户端既上传正常对象、也上传损坏对象；同一个多段对象的**每个 part 独立**可能损坏或正常。因此：
   - 普通对象（ETag 32 位 hex）也可能是损坏的（含 chunked 帧残留）。
   - 多段对象的某些 part 可能损坏、其它 part 正常——必须逐段探测，不能整体跳过。
   - **多段 trailer part 不落盘**：trailer 类编码（`STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER`、`STREAMING-UNSIGNED-PAYLOAD-TRAILER`）作为多段 part 上传时私有存储报错、对象不落盘（见根 `AGENTS.md §1`）。因此多段对象落盘的 part 只可能是普通 PUT 或 `STREAMING-AWS4-HMAC-SHA256-PAYLOAD`（非 trailer 签名 streaming）——多段探测只需抓段首 `chunkSigRe`，不会遇到真实 trailer marker。trailer 损坏检测（`trailerRe`）只对单次 PUT 场景有效。
5. **三类损坏特征分布在 part 的不同位置**：
   - `STREAMING-AWS4-HMAC-SHA256-PAYLOAD` 和 `-TRAILER`：段首是 `<hexlen>;chunk-signature=<签名>\r\n`（当前 `chunkSigRe` 抓这个，强特征）。**签名不固定是 64 位**：SigV4 的分块签名是 HMAC-SHA256，64 位十六进制；分块也可以用 SigV4a 签名（`x-amz-content-sha256` 是 `STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD` 或它的 `-TRAILER` 形式，AWS 用户指南的 `x-amz-content-sha256` 取值表列了这两种），这种签名不是 64 位：AWS SDK for .NET 把它写成十六进制并用 `*` 补齐到 144 个字符，长度还写成大写十六进制（`sdk/src/Core/Amazon.Runtime/Internal/Util/ChunkedUploadWrapperStream.cs` 的 `ConstructOutputBufferChunk`）。私有存储收不收 SigV4a 的请求没有验证。注：`-TRAILER` 变体作为多段 part 不落盘（私有存储报错），但作为单次 PUT 仍落盘——单次 PUT 场景下 `chunkSigRe` 对它冗余覆盖（每段首有 `;chunk-signature=`）。
   - `STREAMING-UNSIGNED-PAYLOAD-TRAILER`：段首是 `<hexlen>\r\n`（弱特征，误报风险高，**不能**单独作判据）；段尾/对象尾是 `0\r\nx-amz-checksum-<algo>:<value>\r\n\r\n`，或者校验和值后面多一个 `\n`：`0\r\nx-amz-checksum-<algo>:<value>\n\r\n\r\n`（AWS 用户指南写明两种都可以、因客户端而异：minio-go 的未签名上传写后一种，aws-sdk-go-v2 和 botocore 写前一种；`trailerRe` 两种都抓，见不变量 16）。marker 在对象的末尾：它后面只可能再有 `\r\n`（指南 Example 1 在 trailer chunk 之后还单列了一个），有别的字节就是对象数据。这个弱特征只当 trailerRe 的前提：尾部的 trailer 标记，只有在对象以 `<hexlen>\r\n` 开头时才算损坏；不以它开头的对象，大对象也不再读尾部的 128 字节。**多段 part 不落盘**，故 `trailerRe` 只在单次 PUT 的 whole-object / tail 探测路径上有效。
   - trailer 类的段首特征太弱，必须靠段尾 trailer marker 抓。

### 1.2 工具职责

本工具**并发**列举并校验对象：
- 普通对象（ETag 为 32 位小写 MD5 hex）→ 判损坏的条件不分大小：开头是签名头（`chunkSigRe`），或者以 chunk 长度行 `<hexlen>\r\n` 开头且尾部有 x-amz-checksum trailer 标记（`trailerRe`）。小对象（`Size <= whole_object_probe_threshold`）一次 Range GET 读全对象（1 次请求）；大对象先读 head@0 的 256 字节：命中 `chunkSigRe` 即损坏，不以 chunk 长度行开头即判干净（不再读 tail，共 1 次请求），否则再读 tail@Size-128 的 128 字节查 `trailerRe`（共 2 次请求）。
- 多段对象（任何非 `^[0-9a-f]{32}$` 的 ETag）→ 按 `multipart_check_mode` 处理：
  - `0`（关闭）→ 直接入 `mp.txt`，不做 Range GET。
  - `1`（offset 检查）→ LIST 带 `internal-list-mp-offset: true` header，服务端把多段 ETag 改写为 `<md5>-<partcnt>-<off0>|<off1>|...`（物理字节偏移）；按**每个 part offset 一次探测 `[off_i, off_i+256]`** = **N 次请求，无 tail probe**（多段只跑 `chunkSigRe`，它匹配段首 `;chunk-signature=`；每个 part 段首由自己的探测覆盖，tail probe 读末段段尾永不命中 → 死请求，已删）；ETag 解析不出 offsets（格式不符或 offset > Size）的对象回落 `list_parse_failed.txt`（根目录，行格式 `bucket\x1fkey`）。`parseMultipartOffsetETag` 始终校验每个 offset ≤ Size（Size=0 是合法空对象：唯一合法 ETag 是 `<md5>-1-0`）。这种空的多段对象不探测，直接记 `ok_mp`（见不变量 16 的 (a)）。
- 列举失败、校验失败分别落不同文件。
- 支持几十亿对象规模，内存有界，背压自调节。探测矩阵与双 regex 细则见不变量 16。

list+check 主模式之外，还有三个各拿一个失败文件做重试的模式，flag 名都带 `-file`（互斥，组成补跑流水线，见不变量 19）：`-list-file`（读上一轮 `list_failed.txt` 的 `prefix\x1f<marker>` 行，从每个失败页续列，仍是一次 S3 扫描）、`-check-file`（mixed 格式重查 check_failed/mp_check_failed/mismatch，HEAD 之后先比 ETag）、`-backup-file`（mixed 格式，HEAD 之后先比 ETag + 读标签和访问权限 + 中转 + ETag 终验 + 写访问权限，**不探测损坏**；备份对象带上源对象的元数据，见不变量 33）。下文的「文件输入模式」只指 `-check-file` 和 `-backup-file`。扫描（全新扫描或 `-list-file` 轮）被杀之后，用 `-resume-list <那一轮的结果目录>` 接着扫（不变量 20）；`-check-file` 运行被杀之后，用 `-resume-check <上一轮的结果目录>` 从它的 checkpoint 接着查（不变量 30）；`-backup-file` 运行被杀之后，用 `-resume-backup <上一轮的结果目录>` 从它的 checkpoint 接着备份（不变量 29）。

**多个桶（2026-12-19 起；设计 `docs/superpowers/specs/2026-12-19-batch-accounts-design.md`）**：配置里写多个账户（`accounts`，每项 `ak`、`sk`、`buckets`）。不带上面六个文件参数的运行是一次**扫描运行**：按配置的顺序逐个桶扫描，`-bkt` 可选（只处理这一个桶），每个桶的结果在运行目录下以桶名命名的子目录里（`<output_dir>_<时间戳>/<桶名>/`），运行目录本身只有 `run.log`（账户、每个桶的结果行、按账户分组的汇总）、`prefix.txt` 和 `ownerIds.txt`（这次执行处理的桶下面出现过的全部 owner，见不变量 31）。没做完的桶用 `-resume-dir <运行目录>` 补完：每个桶按它目录里已有的文件决定是跳过、从 `list_checkpoint.txt` 接着扫、重试失败的部分，还是从头扫；每次执行每一类最多做一轮（不变量 31）。扫描一个桶的代码不变：`scanBucket` 在每个桶的子目录上运行。上面六个参数各处理一个桶，必须带 `-bkt`，结果照旧直接写在 `output_dir` 下。多个桶的重查怎么做还没有定；多个桶的备份是下面说的备份运行。

**备份运行（2026-12-20 起；设计 `docs/superpowers/specs/2026-12-19-batch-backup-design.md`）**：`-backup-dir <扫描运行的目录>` 以一次扫描运行的目录为输入，按配置的顺序逐个桶备份，`-bkt` 可选（只处理这一个桶）。每个源桶写进 `backup_buckets` 里它自己的备份桶。运行分两步：先把每个桶要备份的行从扫描目录里合并出来（`<扫描目录>/<桶名>/` 下各 owner 目录的 `corrupted_objects.txt`、`corrupted_mp.txt` 接成 `<备份运行目录>/<桶名>/backup_list.txt`），全部合并完才开始备份第一个桶，之后不再读扫描目录。备份运行目录是 `backup_output_dir` 加时间戳，里面每个桶一个子目录，文件和单桶的 `-bkt 桶名 -backup-file` 相同；运行目录本身有 `run.log` 和 `scan_dir.txt`（只记输入在哪里）。没做完的用 `-resume-dir <备份运行目录>` 补完：只看备份目录，每个桶按它目录里的清单、行号记录和失败文件决定是跳过、从行号接着做，还是重试一轮（不变量 32）。备份一个桶的代码不变：`backupBucket` 在每个桶的子目录上运行。

**不在本工具范围**：修复损坏对象（另行处理）。

## 2. 技术栈

- Go 1.27（`go.mod` module `chunked_check_tool`）
- `github.com/aws/aws-sdk-go-v2`（`aws`、`aws/transport/http`、`aws/signer/v4`）+ `service/s3` + `credentials` + `smithy-go`：**AWS SDK v2，path-style 寻址**（迁移自 minio-go——minio-go 在客户端按 S3 3-63 命名规则拒绝短桶名，自研 S3 接受它们；aws client 无此校验）。用 `s3.ListObjects`（V1）拿 Contents + CommonPrefixes，用 `s3.GetObject` + `Range: "bytes=a-b"` 做 Range GET。client 用 `s3.New` + 全显式 options 构造（**不用 LoadDefaultConfig**——环境变量和 ~/.aws/config 不得泄漏进数据完整性工具的凭证/重试行为）。中转 PUT 走 `withUnsignedPayload`（见不变量 21）。LIST 请求按 `encoding_type_url` 配置带 `EncodingType=url`，wire 上 server 字段（key/prefix/marker）URL 编码，出口由 `wireDecoder` 统一 `QueryUnescape` 解码（见不变量 22）
- `gopkg.in/yaml.v3`（配置）
- TLS：`scheme=https` 时 `InsecureSkipVerify=true`（用户明确要求忽略证书）

## 3. 模块布局

| 文件 | 职责 |
|---|---|
| `main.go` | flag 解析（`-bkt` 可选：只处理这一个桶，它须在 `accounts` 里；`-resume-dir` 补完一次扫描运行或备份运行；六个单桶参数必须带 `-bkt`）、`scanBucket`/`checkFileBucket`/`backupBucket`（扫描、重查和备份移成的三个函数，多返回一份统计数字；`run`/`runCheckFile`/`runBackup` 的参数和返回值不变，转调它们）、`printUsage`、**不拦截任何信号**（Ctrl-C / kill 直接终止进程，见不变量 19）、`run`/`runBackup`/`runCheckFile` 编排、worker 启停、stats 写盘；进度 ticker（`StartProgress`：worker 启动前起、summary 之前 `Stop`，每 `progress_interval_sec` 一行；点名阈值取 `inflight_threshold_sec`（`printer.SetInflightAfter`）；行尾的 `q=pfx:N obj:N` 由 `printer.SetQueueSnapshotProvider` 提供——`q.Len()` 加 `len(objCh)`，在两者建好之后、ticker 启动之前注册；每类 worker 一张活动表 `workerPool`，worker 循环里 `begin`/`end`，`newWorker(..., act *workerSlot, ...)` 把该 worker 的那一行交给它的 S3Client，见不变量 28）；`scanBucket`/`checkFileBucket`/`backupBucket` 开头调 `preflightCheck`（HEAD bucket 探测每个 endpoint；一次执行里第一个开始处理的桶要求所有节点都应答，之后的桶有一个应答就通过，并把不应答的节点记进日志；探测超时时报错写明是哪一步，`probeTimeoutStep`；见不变量 27）；归档清单的上传走 `archiveNode` 选出的节点（检查确认应答的，见不变量 27）；`newWorker` 把每个 worker 绑定到一个节点（`endpoints[workerIdx % 节点数]`，整轮不换，见不变量 10），check/backup worker 各带一个 `newSlowMode` 慢速模式、循环由 `runWorker` 驱动，`newNodeStatus` 建共享节点表、`printer.SetNodeStatusProvider` 把 `nodes_ok` 接进进度行（见不变量 10、28）；快照循环和列举 worker 都在种子之后启动，第一份快照同步写（见不变量 20）；`run()` 注入 `debugLogger`（cfg.DebugLog=true 时 Debug-level slog 路由 stdout→run.log）和 `listLogger`（`list_failed.log` 的 Warn-level slog）到 S3Client，调 `stats.SetLatencyWindow(cfg.LatencyWindowSec)`；`runBackup` 在 `create_backup_bucket` 开启时先调 `createBackupBucketIfMissing`（对备份桶发 HEAD，404 才 `CreateBucket`，别的应答原样报错，见不变量 32） |
| `config.go` | `Config` 结构体 + `LoadConfig`（YAML，带默认值）；`max_keys` 默认 1000、超出 1..1000 报错；`latency_window_sec` 默认 60 拒负值；`progress_interval_sec`、`inflight_threshold_sec` 默认 10、0 等于不配，负值 / NaN / 无穷大报错；`failure_threshold` 默认 3、0 等于不配，负值报错（int）；`slow_mode_interval_sec` 默认 60、0 等于不配，负值 / NaN / 无穷大报错（浮点秒，运行时经 `secondsFromConfig` 换 Duration）；`secondsFromConfig(v, 默认秒数)` 把这类浮点秒换成 `time.Duration`（四舍五入到纳秒后不足 1ns 的也取默认），`inflightThreshold(cfg)` 就是它对 `inflight_threshold_sec` 的调用；`Account`/`Config.Accounts`（`accounts`）、`validateAccounts`（至少一项；每项 `ak`、`sk`、`buckets` 填全；桶名能当目录名：不是 `.`、`..`，不含 `/`、`\`；同一个桶名只出现一次）、`buckets(only)`（按配置的顺序列出要处理的桶，`only` 非空时只选它）、`forBucket(bucket)`（复制配置，填入该桶所属账户的 `AK`、`SK` 和它在 `backup_buckets` 里的备份桶；`Config.AK`、`Config.SK`、`Config.BackupBucket` 不从文件读）、`BackupBuckets`（`backup_buckets`：源桶名到备份桶名的映射）、`checkBackupBuckets`（备份开始前检查整份映射：`accounts` 里的两个桶不能映射到同一个备份桶，备份桶不能是 `accounts` 里的桶；值为空的条目和源桶不在 `accounts` 里的条目跳过，见不变量 32）、`CreateBackupBucket`（`create_backup_bucket`，备份桶不存在时是否自动创建，默认关闭）、`VerifyBackupMetadata`（`verify_backup_metadata`，备份后是否读回核对备份对象的元数据，默认开；不经 `LoadConfig` 直接构造的 `Config` 是关）、`SigV4CollapseSpaces`（`sigv4_collapse_spaces`，签名时是否把请求头的值里连续的空格折成一个，默认开，见不变量 21；不经 `LoadConfig` 直接构造的 `Config` 是零值（不折叠））、`SigV4SignContentHeaders`（`sigv4_sign_content_headers`，备份上传的六个标准内容头是否参与签名，默认开，见不变量 33；不经 `LoadConfig` 直接构造的 `Config` 是零值（不签））、`preflightTolerant`/`healthyEndpoints`（不从文件读：多桶的运行在第一个处理过的桶之后设置前者，`preflightCheck` 填后者，见不变量 27） |
| `slowmode.go` | worker 绑定节点与慢速模式（见不变量 10）：`slowMode`（一个 worker 的连续失败计数：`failed` 记一次、`succeeded` 清零并退出慢速模式，达到 `failure_threshold` 进入慢速模式，`wait` 在取下一项之前等 `slow_mode_interval_sec`）、`newSlowMode`（`FailureThreshold<=0` 的 Config——不经 `LoadConfig` 直接构造的——返回 nil，nil 上每个方法都不做事）、`nodeStatus`（每个节点一个原子计数：绑在它上面、此刻处在慢速模式的 worker 有几个，大于 0 即被隔离；`enter`/`leave` 在 0→1、1→0 时返回真——那是 run.log 打隔离/恢复行的时刻；`Counts` 供进度行的 `nodes_ok`）、`NodeStatus`（`Counts` 的返回值：OK=没有被隔离的节点数、Total=节点总数，`progress.go` 的进度行打 `nodes_ok` 用的就是它；类型声明在本文件）、`newNodeStatus`、`nodeVerdict`（一项任务的请求对该 worker 的节点说了什么：`nodeUntested` 这一项没发请求——什么都没说；`nodeAnswered` 节点应答过——请求成功或任何 4xx，当成功；`nodeFailed` 请求失败且不是 4xx（没有应答或 5xx），随附该算的错误）、`verdictFromErr`（把一个请求错误映成 verdict：4xx → `nodeAnswered, nil`，其余 → `nodeFailed, err`）、`runWorker`（check/backup 的 worker 循环：`slow.wait()` → 取一项 → `begin`/`end` 之间 `handle`，按其返回的 verdict 分流——`nodeFailed` 喂 `slow.failed`、`nodeAnswered` 喂 `slow.succeeded`、`nodeUntested` 两者都不喂，连续失败次数和慢速模式保持原样，只是跳过下一项之前的那次等待）、`slowModeErr`（只有节点出故障才算失败：没有拿到 HTTP 应答，或 5xx；4xx 滤成 nil——对象不在不算失败）、`errorSummary`（隔离行的错误摘要，如 `503 ServiceUnavailable`） |
| `s3client.go` | `S3API` 接口、`S3Client`（`awsS3API` 接口包装 `*s3.Client`，LIST 只发 V1）、`PutObjectLocal`（归档流式上传，>16MiB 自动分段 multipart）/`PutObjectStream`（中转流式上传，`withUnsignedPayload`）的双流式设计（**任何路径不整文件缓冲**）。备份带元数据加的三个请求和两个中间件（2026-12-24 起，见不变量 33）：`GetObjectTagging`（读标签）、`GetObjectACL`（读访问权限，`withRawResponseBody` 把应答正文原样留下，并返回 SDK 解析出来的结构：Owner 和授权列表）、`PutObjectACL`（写访问权限，`withRawRequestBody` 把给定的字节原样作为请求体），两个中间件都加在 `middleware.After`；`withRawExpires` 在 `Expires` 非空时把它原样写进上传请求（值不要求是 HTTP 日期）；`withUnsignedContentHeaders`（2026-12-29 起，`sigv4_sign_content_headers` 为 false 时挂在 `PutObjectStream` 和 `CreateMultipart` 上：Serialize 末尾删掉 SDK 补的默认 `Content-Type`，`Signing` 之后写上六个内容头里有值的，见不变量 33）。worker 绑定节点：每个 worker 一个 client、绑定的节点整轮不变，失败的请求**原样返回给调用方**（不重试、不换节点），由调用方写 `list_failed`/`check_failed`/`backup_failed`。**请求在途上报**（进度行的 `inflight`，见不变量 28）：`SetActivity` 给客户端挂上所属 worker 的 `workerSlot`，之后 `c.api` 是 `tracedAPI`——`awsS3API` 的 11 个方法在它里面逐个列出，每个请求发出时写 `slot.req`、返回（成功或失败）时清零。`NewAWSClient` 在 `http.Transport` 上绑 `DialContext`（`dial_timeout`，默认 10s 兜底黑洞 IP）和 `ResponseHeaderTimeout`（`response_header_timeout`，默认 30s，0 = 不限时；transport 级的设置，对所有请求生效。**它是 LIST、HEAD、GET 唯一的超时**：2026-12-02 起这几个读请求在代码里没有自己的超时——此前 HEAD 和 GET 各带一个 30 秒的 ctx 超时，配了 12 秒的 `response_header_timeout` 也要 30 秒才放弃（实测），用户要求三者共用这一个配置后删掉。`TestReadsCarryNoTimeoutOfTheirOwn` 用 `go/parser` 检查这些函数里没有 `WithTimeout`/`WithDeadline`；2026-12-24 起读标签、读访问权限、写访问权限这三个请求也不带自己的超时，检查范围跟着加了它们。这一组钉子 2026-12-02 用 8 处故意改坏验过，全部被抓住），TLS 握手固定 10 秒（`tlsHandshakeTimeout`，不可配置；2026-12-02 补上——自建的 transport 不带 SDK 默认的 10 秒，此前 `https` 下握手卡死没有任何超时）；所有 s3 client 构造（`newWorker`——worker client 和归档上传的 client、preflight）共用这三项；`NewAWSClient` 末尾接受可选的 API option，`newWorker` 在 `sigv4_collapse_spaces` 为 false 时传 `sigV4Options` 的那一个（不变量 21）；preflight 和建桶的 client 不传，它们只发 HeadBucket 和 CreateBucket。**每次超时要乘 3**：SDK 自己对同一次请求最多尝试 3 次（`retry` 包的 `DefaultMaxAttempts`），节点不应答时每次尝试到 `response_header_timeout` 被切断，一次请求要到约 3 倍之后才报错，报错原样返回给调用方（2026-12-02 实测：`response_header_timeout: 2` 的 LIST 对不应答的节点发了 3 个请求、6.1 秒后报 `exceeded maximum number of attempts`）。回归钉：`TestNewAWSClientCapsTheTLSHandshake`、`TestListPageTimesOutOnANodeThatNeverAnswers`。**wire 层**：`wireDecoder`（`encoding_type_url` 开时 `QueryUnescape` 出口解码，失败 warn 一次到 `listLogger`，保留原值 best-effort）、`encodingTypeURL()`/`SetLoggers()`（debug=list-page req/resp/err，list=warn 信号，两者 nil 安全）。NextMarker 与 Contents key 回退两个 next 源都出口解码。`listPageOnce` 三个 Debug 点：req（marker/delim/maxKeys）、err（req_id + 完整 err）、resp（next/truncated/nContents/nCP）。测试替身在各自 _test.go：`FakeS3`（fakes3_test.go，S3API 级）、`fakeCore`（s3client_v1_test.go，awsS3API 级）、`scriptedS3`（lister_test.go） |
| `lister.go` | `Lister`（无 `s3` 字段；`Run`/`processPrefix` 接 `s3` 参数；`Run` 的 `act *workerPool` 非空时在该 worker 取出目录时 `begin`、目录做完时 `end`，供进度行数活跃的 lister，见不变量 28；`Run` 里 `newSlowMode` 给该 worker 建慢速模式——取目录之前 `slow.wait()`、`processPrefix` 的错误喂 `slow.failed`（404 先经 `slowModeErr` 滤掉），`SetNodeStatus` 注入共享节点表，见不变量 10）、无界队列 BFS、`inflight` atomic 计数、`recordListFailure`（记录未完成页的游标，见不变量 20）、`listedPages`（`-resume-list` 轮的小表，键是「前缀、页起始 marker、页结束 marker」：两头都对得上的页重列时子目录不入队，见不变量 20）；目录被 worker 取走时经 `Queue.Pop` 的回调（`onStart`）登记进进度表；`checkShortResponse` 包级函数（IsTruncated 且 entries<max_keys 告警，见不变量 23） |
| `journal.go` | journal 的写入半边：`JournalTracker` 进度表（只放「已取出、没做完」的目录：`StartPrefix` 取出时登记、`RegisterPage` 整页登记对象数和这一页自己的起始 marker、`Terminal`/`MarkPaginationDone` 完成即删、`Snapshot` 复制）、行格式（`parseJournalLine`/`formatJournalEvent`：`discovered`/`cursor`/`listed`，旧 `done` 行报错）、`writeJournalSnapshot`（锁队列 → 复制进度表 → `FlushAndSync` → 写 `list_checkpoint.txt.tmp` → fsync → 改名覆盖，每次整体覆盖）、`StartJournalCheckpoints`/`JournalRunner.Stop`（第一份同步写，之后按间隔，`Stop` 时写最后一份），见不变量 20 |
| `journal_resume.go` | journal 的读取半边：`seedFromJournal` 逐行读快照，目录行（`discovered`/`cursor`）入队，`listed` 行进 `Lister.listedPages`，不建全量表；任何读错误（打不开、残行、坏行、没有目录行）都报错——什么都不扫、不写快照，见不变量 20。读文件的循环是 `forEachJournalRow`（逐行读、检查最后一行完整、把每一行交给回调），`seedFromJournal` 用它来排队，`batch.go` 的 `checkpointUsable` 用同一个函数只读不排队 |
| `resume_list.go` | `-list-file` 模式：`parseResumeListLine` 解析 `\x1f` 分隔行（`splitEscaped2` 在第一个 `\x1f` 切分，每段 `QueryUnescape`）、`readResumeList` 逐行解析+违约分流（whitespace-only 行/无效 %XX → parse_failed；正常 → entries）。**空行 `""` 是合法条目**（根 prefix 第一页失败，prefix=="", marker==""），不丢——否则用户没配 `-prefix` 时第一页 LIST 失败的 run 无法 resume |
| `checker.go` | `Checker`（不持 ctx；探测用 `context.Background()`，读请求没有自己的超时，只受 `response_header_timeout` 约束，见不变量 12）；`Handle` 每条路径带 `nodeVerdict` 和错误返回（见不变量 10：请求出错且不是 4xx → `nodeFailed` 带该错误；4xx、干净、损坏 → `nodeAnswered`；空对象、没有 offsets 的多段对象这类**不发请求**就落定的路径 → `nodeUntested`——`-check-file` 的行先 HEAD，HEAD 应答后的所有路径都算 `nodeAnswered`），`runWorker` 按 verdict 喂 slow mode、`isNormalETag`（严格 32 位小写 hex）、`chunkSigRe`/`trailerRe`/`chunkSizeLineRe`（三条判定规则，也是代码里那一组正则的三个字段名；配置可用 `chunk_sig_regex`/`trailer_regex`/`chunk_size_line_regex` 替换，`LoadConfig` 编译一份留在 `Config` 里、`cfg.patterns()` 取用，见不变量 16）、`runProbes`/`buildProbesStatic`（探测矩阵）；`extractHTTPStatusCode`/`extractS3Code`/`extractRequestID` 三个错误字段提取器（`errors.As` 到 `*awshttp.ResponseError`，nil 安全） |
| `backup.go` | `BackupChecker`：HEAD → ETag 门（HEAD 的 ETag 必须等于行里的）→ 读标签（HEAD 报了标签个数才读）→ 读访问权限 → 中转（带八项内容信息和标签）→ ETag 终验 → 写访问权限 → 读回核对（`verify_backup_metadata` 开时，见不变量 33）（**不探测**，见不变量 18、33）；两个客户端：`worker` 绑源桶、`backupS3` 绑备份桶（读回核对用）；`Handle` 每条路径带 `nodeVerdict` 和错误返回（见不变量 10：HEAD/读标签/读访问权限/中转/写访问权限/读回核对的请求失败且不是 4xx → `nodeFailed`；4xx（对象不在了、请求被拒绝）、mismatch、ETag 终验失败、访问权限的应答正文是空的、读回核对发现不一样、备份成功 → `nodeAnswered`；备份任务总先发 HEAD，没有 `nodeUntested` 路径），`runWorker` 按 verdict 喂 slow mode；relayRegular/relayMultipart 流式中转 |
| `object_meta.go` | 备份带元数据用到的类型和两个函数（2026-12-24 起，见不变量 33）：`ObjectHead`（一次 HEAD 应答：ETag、大小、八项内容信息、标签个数 `TagCount`——应答里没有 `x-amz-tagging-count` 时是 nil）、`Tag`（一个标签的名字和值）、`UploadMeta`（上传请求除了字节还带什么：八项内容信息、标签；空字段不进请求）；`encodeTagging`（标签编码成 `x-amz-tagging` 的值：名字和值分别 `url.QueryEscape`、空格写成 `%20`，`=` 连接，多对之间 `&`，顺序照读到的）、`uploadMeta`（把 HEAD 应答和标签合成 `UploadMeta`） |
| `backup_verify.go` | 读回核对（2026-12-25 起，见不变量 33）：`verifyBackupObject`（读备份对象的 HEAD、标签、访问权限，和上传时带过去的比）、`verifyContentHeaders`/`verifyUserMetadata`/`verifyTags`/`verifyACL` 四个比较函数、`verifyMismatch`（对不上的错误类型，不是请求出错） |
| `sigv4_spaces.go` | 签名时请求头值里的连续空格（2026-12-25 起，见不变量 21）：`sigV4Options`/`withoutSpaceCollapsing`（客户端的 API option）、`keepSpacesSigner`（Finalize 中间件，插在 SDK 的签名中间件之后）、`resignWithoutCollapsing`（只在 SDK 的清理会改动签名头的值时重算签名） |
| `backup_list.go` | 结果目录里本轮的清单，`-check-file` 和 `-backup-file` 两种模式共用：`runFiles`（一个模式的两个文件名和它在日志里的称呼；`backupRunFiles` 是 `backup_list.txt` / `backup_checkpoint.txt` / `backup:`，`checkRunFiles` 是 `check_list.txt` / `check_checkpoint.txt` / `check:`）、`backupListName`、`putRunList`（新清单写进 `.tmp` 并 fsync，删除目录里本模式的 checkpoint，再改名——清单要么完整要么不变，旧的 checkpoint 不会指向新的清单）、`copyRunList`（`-check-file` / `-backup-file` 把输入文件复制进去）、`writeResumeList`（`-resume-check` / `-resume-backup` 把上一轮清单里 checkpoint 之后的行写进去；checkpoint 超过清单行数时报错）、`copyRowsAfter`、`runListInPlace`（清单已经在结果目录里时用：读出行号记录和清单的行数，不写清单；行号超过清单行数时报错） |
| `backup_checkpoint.go` | 清单类模式的行号 checkpoint，`-check-file` 和 `-backup-file` 共用：`rowTracker`（安全行号 = 最早一个还没处理完的行的前一行；`handled`/`safeRow`；`newRowTrackerAfter` 让安全行号从一次执行之前已经处理到的那一行开始）、`readCheckpoint`/`writeCheckpoint`（内容是行号，先写 `.tmp` 再改名）、`rowCheckpoints`（`Start`/`Stop`/`write`：取行号 → `FlushAndSync` → 写文件 → run.log 记一行 `<check 或 backup>: checkpoint <路径>: row N`）、`backupJob`/`parseBackupJob`、`backupCheckpointInterval`、`checkCheckpointInterval`。见不变量 29、30 |
| `file_source.go` | 泛型 `fileSource[T]`：两个文件输入模式（-check-file/-backup-file）共用的逐行读取骨架（读行→parse→parse_failed 记录→push），`MalformedLineError`。`handledBefore` 是上一次执行已经处理到的行号：这些行不读、不计入 `read`，读到的行沿用它们在清单里的行号。可选的回调 `onMalformed`：每一行坏行写进 `parse_failed.txt` 之后，用它的行号调用一次，`-check-file` 和 `-backup-file` 两种模式的 checkpoint 靠它知道这一行已经处理完（不变量 29、30）。读到一半出错时返回带路径和行号的错误（单行超过 1 MiB 上限算读错）；`runCheckFile` / `runBackup` 把它返回给 `main`：已读入的行照常处理、汇总照常打印，然后进程以退出码 1 结束。文件打不开到不了这里：两种模式都先把输入复制成结果目录里的清单，复制那一步就失败，不处理任何对象、不打印汇总，退出码 1 |
| `check_file_run.go` | `checkJob`/`parseCheckJob`（`-check-file` 清单的一行 = 任务加行号） |
| `check_file_source.go` | `parseCheckFileLine`：mixed 格式 → VerifyTask（委托 `parseMixedLine`，HeadFirst=true） |
| `multipart_line.go` | `parseMultipartLine`：mixed 格式的多段行（`bkt\x1fkey\x1f<md5>-<partcnt>\x1foff...`）→ VerifyTask（带 `LineETag`）；`parseMixedLine` 的多段分支委托于此（规则：ETag 是 `<md5>-<partcnt>`、offset 个数等于 ETag 里的分段数、offset0=0、严格递增） |
| `backup_source.go` | `parseMixedLine`：mixed 格式（`bkt\x1fkey\x1f<etag>` / `bkt\x1fkey\x1f<md5>-<partcnt>\x1foff...`）→ BackupTask（-check-file 与 -backup-file 共用的解析器）；`splitObjectRow` 应用每种行共有的规则（桶名、key 非空、key 和 ETag 两个字段 `QueryUnescape`）并交出 ETag 之后的字段；普通行的 ETag 必须是 32 位小写 hex，多段行委托 `parseMultipartLine` |
| `mpoffset.go` | offset-etag 检查的三个原语：`withMpOffsetListHeader`（per-call `s3.Options` mutator，经 Build middleware 给**单次** LIST 请求注入 `internal-list-mp-offset: true`；只被 `listPageOnce` 在 LIST 调用点传入——"仅 LIST"是结构保证，无请求形态嗅探。Build 在签名前运行，非 x-amz 名不参与 SigV4 签名）、`parseMultipartOffsetETag(etag, size)`（服务端 ETag 格式 `<md5>-<partcnt>-<off0>|<off1>|...`，**ETag 内部分隔符仍是 `|`**——这是服务端 wire 格式不能改；解析按 `strings.Split(parts[2], "|")`，规则对齐 parseMultipartLine；始终校验每个 offset ≤ Size，Size=0 是合法空对象）、`multipartETagWithoutOffsets`（把带 offsets 的 `<md5>-<partcnt>-<off0>|...` 变回 `<md5>-<partcnt>`；offset 模式下任务和结果行里的 ETag 用它，`resolveOffsets` 调用） |
| `output.go` | channel + writer goroutine（per-owner 分目录 fan-out + 根目录全局），`FileInputMode` 门控（FileInputCheckFile 强制 mp 输出开启、开 mp.txt 漂移回落、恒开 ok_objects/ok_mp；FileInputRecheck 是扫描运行补完时的重查，ok 文件跟配置的开关；mode=offset 开 list_parse_failed.txt/log），`bufio.Writer` 64KB，append 模式（OwnerID 为空 → `_unknown/`；打开已有的结果文件追加时，文件不以换行结尾就先写一个换行——`openAppend`，见不变量 19）。**行分隔与转义**：`const rowSep = "\x1f"`（ASCII Unit Separator，S3 key 可含 `|` 故弃用 pipe），server 字段（key/prefix/marker/ETag）写入时过 `escapeServerField`（S3 `encoding-type=url` 的编码规则，见不变量 22），bucket 来自 CLI 不转义，offsets 是纯数字不转义，owner 非空时为 `[a-z0-9]+`，不转义（`renderLineFmt` 原样写 bucket，key 和 ETag `escapeServerField`）。**每个对象行的第三个字段都是对象的 ETag**：普通对象是它的 MD5，多段对象是 `<md5>-<partcnt>`（分段数在 ETag 里，不再单独占一个字段）；多段行在 ETag 后面紧跟 offsets。`ListLogger()` 访问器返回 `list_failed.log` 的 slog 给 s3client wire 层用。`WriteShortResponseWarning` 写到 listLogger（非 debug_log 门控——生产信号不能被吞）。`FlushAndSync`：排空各输出 channel、刷盘、对每个已打开的结果文件 fsync，返回第一个错误（journal 快照用它，见不变量 20） |
| `queue.go` | 无界队列（slice + mutex + cond），阻塞 `Pop(onPop)`（回调在队列锁内、条目离开队列之后执行），`Close` 广播唤醒所有等待者；`Len` 读计数器、不拿锁（快照持锁写文件期间进度行不被卡住）；`snapshot` 在锁内把条目切片交给回调（快照用，回调不得改切片、不得留引用） |
| `stats.go` | atomic.Int64 计数器 + `StatsSnapshot` + `PrintSummary`（按 `RunMode` 分模式输出指标集；写入 stdout，被 `mwOut` tee 进 run.log）；`listLatency`/`getLatency` 两个 `*LatencyTracker`（LIST 和 GET 请求在当前周期内的耗时；`SetLatencyWindow(cfg.LatencyWindowSec)` 同时设置两者的周期长度，`AddListCall`/`AddGetCall` 各往里记一个样本），快照字段 `ListLatencyAvgMs`/`ListLatencyMaxMs`、`GetLatencyAvgMs`/`GetLatencyMaxMs`（进度行的 `list_avg_ms`/`list_max_ms`、`get_avg_ms`/`get_max_ms` 用它们）。耗时不保存从运行开始累计的值；汇总里也没有请求耗时，只有请求次数（`list_calls`/`get_calls`）和第一行的 `total_sec`（整轮运行的秒数）；`snapshotValues(snap, mode)` 把快照的数字写成一行 `名字=值`，`total_sec` 在最后，每个数字都和同一模式的汇总里的一样，供扫描运行和备份运行的 `run.log` 用（备份模式 `ModeBackup` 的数字是 `read`、`backup_ok`、`backup_failed`、`backup_mismatch`、`parse_failed`）；数字只属于产生这份快照的那一次运行，不跨运行累加 |
| `progress.go` | 进度行与 worker 活动表。`ProgressPrinter.Print`（按 `RunMode` 输出统计字段 + `(rate=N/s)` + 每个 worker 池的 `<name>_active=忙/总` + `nodes_ok=<正常>/<总数>` + 行尾 `q=pfx:N obj:N`（`QueueSnapshot`：等列举的目录数、等检查的对象数，来自 `SetQueueSnapshotProvider` 的回调；文件输入模式只有 `obj`；回调为 nil 时不打）；`ProgressPrinter` 自身不带锁——只有 ticker 这一个 goroutine 调 `Print`；有 worker 的请求在途达到点名阈值时紧跟一行 `  inflight: <name>-<i> (<时长>)`；整个输出一次 `Write`）、`workerSlot`/`workerPool`（每 worker 一行两个 `atomic.Int64`：`busy` = 1 手上有活、0 在等；`req` = 在途请求的发出时刻，0 表示没有；只有 worker 自己写、ticker 读）、`clockOrigin`/`monoNow`/`monoSince`（请求计时用的单调时钟 = `time.Since` 进程启动时刻）、`runProgressTicks`/`StartProgress`/`ProgressRunner.Stop`（独立的 ticker goroutine，每间隔打一行；`Stop` 等它退出才返回）、`QueueSnapshot`/`SetQueueSnapshotProvider`（行尾的 `q=pfx:N obj:N`；回调每个间隔调一次，不得阻塞——`Queue.Len` 不拿队列锁，journal 快照锁着队列写文件的那几秒进度行照打）、`SetNodeStatusProvider`（`nodes_ok=<正常>/<总数>`：没有被隔离的节点数/节点总数，来自共享节点表 `nodeStatus.Counts`，快照类型 `NodeStatus` 声明在 `slowmode.go`；四种模式都打，只给个数、绝不写节点地址——地址在 run.log 的隔离/恢复两行里；没配 provider 不打）、`perSecond`（上一行到这一行的进度速率）、`SetInflightAfter`（点名阈值，存在 `ProgressPrinter.inflightAfter`：默认 `defaultInflightThresholdSec` 秒，`scanBucket`/`backupBucket` 按 `inflight_threshold_sec` 设）。耗时字段都是**当前周期内**的，按请求类型命名：LIST 是 `list_avg_ms`/`list_max_ms`（两种扫描模式的进度行），GET 是 `get_avg_ms`/`get_max_ms`（扫描模式和 `-check-file` 的进度行；`-backup-file` 的进度行只有 `get_avg_ms`，恒为 0：这个模式不发探测用的 RangeGet，读标签、读访问权限的请求不计入）。从运行开始累计的平均值不再打印（2026-12-02 起，见不变量 14）。详见不变量 28 |
| `latency.go` | `LatencyTracker`：按固定长度的周期计量耗时，每个周期到期后重置，`Record(d)`/`Snapshot()`/`SetWindow(d)`，零值可用（1 分钟默认周期首用锁定）；LIST 和 GET 各一个，给进度行提供周期内的平均耗时和最长耗时（`list_avg_ms`/`list_max_ms`、`get_avg_ms`/`get_max_ms`） |
| `batch.go` | 扫描运行（多个桶，不变量 31）：`runScanBatch`（按配置的顺序逐个桶处理，写运行目录的 `run.log`：`=== accounts ===`、`bucket=X start`、每个桶的结果行、按账户分组的汇总、`buckets=N ok=A not_ok=B`；有桶不是 `ok` 时返回写明补完命令的错误）、`scanBucketInRun`（新的运行：删掉桶目录里旧的结果后从头扫；存储拒绝访问记 `not_scanned`）、`finishBucketInRun`（`-resume-dir` 对一个桶的处理）、`scanBucketDone`（做完的三个条件）、`recheckInProgress`、`startRecheckRound`（用 `putRunList` 写新一轮重查的 `check_list.txt`，并返回是否开始了新一轮）、`bucketDone`（带着「重查是否在进行」的做完条件）、`readScanPrefix`（`prefix.txt` 缺失或读不出来时返回错误）、`checkpointEmpty`、`checkpointUsable`（`list_checkpoint.txt` 能否用来接着扫，不能时带原因；只读文件、不排队，和 `seedFromJournal` 共用读文件的 `forEachJournalRow`）、`clearBucketResults`、`isScanRunDir`（按整行认：`run.log` 里时间之后的内容正好是 `=== accounts ===`；它调用的 `runLogSays` 也被 `isBackupRunDir` 用来认备份运行的目录，那一行是 `=== backup accounts ===`）、`writeScanPrefix`/`readScanPrefix`（`prefix.txt`）、`withBucketLog`（扫描、重查、备份三者共用：打开桶自己的 `run.log`，处理期间的输出和 `log` 包的行写到终端和这个文件，结束后 `log` 包恢复写 `os.Stderr`）、`scanWithBucketLog`/`recheckWithBucketLog`（经它运行：处理期间 `log` 包的输出写进桶自己的 `run.log`；最后一个参数 `alone` 说明这一步是不是该桶在这次执行里唯一的一步，是才自己打印汇总）、`printBucketSummary`（一次执行里列举和重查都做时，把两步的数字合成一个汇总写进桶自己的 `run.log` 和终端）、`bucketResult`（一次执行对一个桶做了什么：状态，`scan`/`recheck`/`backup` 三类数字行，以及备份运行记下的「扫描没做完的原因」`ScanUnfinished` 和扫描目录 `ScanDir`；`lines` 是它写进运行记录的行）、`writeOwnerIDs`（执行结束时读每个桶目录下的子目录名，去重、排序后写进运行目录的 `ownerIds.txt`；`runScanBatch` 在处理任何桶之前先删除这个文件，见不变量 31） |
| `batch_backup.go` | 备份运行（多个桶，不变量 32）：`startBackupBatch`（`-backup-dir`：所有检查都在写任何文件之前；然后删掉每个桶目录里旧的 `.txt`，写 `scan_dir.txt`，交给 `runBackupBatch`）、`runBackupBatch`（一次执行：新的运行先给每个桶合并清单、全部合并完才逐个桶备份；补完把每个桶交给 `finishBackupBucketInRun`；写运行目录的 `run.log`：`=== backup accounts ===`、`run=new` 或 `run=resume` 的一行（`dir=… scan_dir=…`）、`bucket=X scan not finished: …`、`bucket=X start`、每个桶的结果行、按账户分组的汇总、末行 `buckets=N ok=A not_ok=B scan_unfinished=K`；有桶不是 `ok` 时返回写明补完命令的错误）、`mergeBucketList`/`mergeScanRows`（把扫描目录里一个桶的损坏对象行原样接成它的 `backup_list.txt`，用 `putRunList` 写）、`scanNotFinishedReason`/`scanNotFinishedLine`（扫描没做完的原因，和运行记录里提醒再备份一次的那一行）、`backupState`/`readBackupState`（桶目录里的清单行数、行号、有没有失败的行）、`backUpBucket`（新的运行里对一个桶的备份：空清单给一行 0，没有备份桶记 `not_backed_up`，否则调 `backupBucket`）、`backupWithBucketLog`（和 `scanWithBucketLog` 一样经 `withBucketLog` 运行）、`backupStopped`（存储拒绝了记 `not_backed_up`，其余错误停下）、`startRetryRound`（把 `backup_failed.txt` 写成新清单后再删它）、`finishBackupBucketInRun`（`-resume-dir` 对一个桶的处理）、`finishBackupBatch`（`-resume-dir` 补完一次备份运行，检查在动任何文件之前）、`isBackupRunDir`、`writeScanDir`/`scanDirOf`（`scan_dir.txt`）、`clearBackupResults`（删桶目录里旧的 `.txt` 和 `.txt.tmp`，`.log` 留着）、`sameDirectory`、`notBackedUp`/`noBackupListErr`；`runBackupBatch` 在 `create_backup_bucket` 开启时、做任何别的事之前，给每个有备份桶的桶调 `createBackupBucketIfMissing` |
## 4. 关键不变量（改动前必须守住）

1. **多段判定严格**：仅 `^[0-9a-f]{32}$`（32 位小写 MD5 hex）算普通对象。大写、长度不对、`<hex>-N`、`<hex>-N-<offsets>`、空值一律按多段处理。**绝不把多段误判为普通对象**。`isNormalETag` 用逐字节循环实现（非正则），不要改成宽松匹配。offset-etag 的 md5 前缀校验复用同款严格性（大写 → 解析失败 → 回落 list_parse_failed.txt，不静默接受）。

1a. **offset 模式的 header 注入与回落**：`multipart_check_mode=1` 且 `is_check=true` 时，LIST 请求经 `withMpOffsetListHeader`（per-call API option，`listPageOnce` 的 LIST 调用点传入）注入 `internal-list-mp-offset: true`——"仅 LIST、绝不 HEAD/GET/PUT"由调用点结构保证。该 header 名**不得**改成 x-amz-/x-obs- 开头（服务端签名计算覆盖这些前缀，注入会被拒；非 x-amz 名在 SigV2/V4 下均可不签）。ETag 解析不出 offsets（服务端未实现/未升级、格式不符、或 offset > Size）→ Offsets=nil → 根目录 `list_parse_failed.txt` + `list_parse_failed.log` 回落（**不再**写 mp.txt）。`parseMultipartOffsetETag(etag, size)` 始终校验每个 offset ≤ Size；Size=0 是合法空对象，唯一合法 ETag 是 `<md5>-1-0`，多段 ETag 的非零 offset > 0 即非法。log 是根目录 slog，字段 `bucket/key/owner/size/etag_len/etag`（完整 ETag 无截断）。**假设服务端只改多段对象的 ETag**——普通对象若也被改写会被判为多段（不漏检损坏，但 list_obj/list_mp 计数失真）。`TestMpOffsetHeaderListOnly` 是回归钉（LIST 带 header、HEAD 不带）。

2. **mode=0 时多段对象跳过 Range GET**：直接写 `<ownerID>/mp.txt`。每行 `bucket\x1f<escaped-key>\x1f<escaped-etag>`（见不变量 22），ETag 是服务端返回的多段 ETag `<md5>-<partcnt>`；行里没有 offsets（这个模式不探测，没有分段边界可用）。mode=1 的多段对象按 offsets 逐段探测（见 14），**不是**无条件跳过 Range GET。

3. **ETag 来源**：list 响应（统一），**不从 Range GET response header 取**。OwnerID 同样来自 list 响应（V1 响应自带 owner，没有开关；`TestListPagePopulatesOwnerID` 是回归钉）。ETag 落地在 `ListPage`/`HeadObject` 出口统一 `trimETagQuotes`（S3 wire 上 ETag 带引号，aws SDK 不剥）。

4. **结果文件按 OwnerID 分目录，处理文件全局**：`corrupted_objects`/`mp`/`corrupted_mp`/`ok_mp`/`ok_objects` 这五类结果文件按 `<ownerID>/<filename>` 路由（OwnerID 为空 → `_unknown/`）；`list_failed`/`parse_failed`/`check_failed`/`mp_check_failed`/`list_parse_failed`/`stats` 留根目录全局。理由：结果文件数量大且天然按 owner 分桶有意义；处理文件全局方便运维统一排查；stats 全局一份避免 owner 分桶后还要汇总。ownerDirName 折叠空/`.`/`..`/含路径分隔符的 OwnerID 到 `_unknown`，防止路径穿越。

4a. **失败分类三文件**（list_failed / parse_failed / list_parse_failed 职责分离）：
  - `list_failed.txt` — S3 LIST 调用失败（5xx/超时/连接错误，404 一样落这里——404 不是失败，但它是节点应答，和一次成功一样把连续失败次数清零，见不变量 10）。行格式 `prefix\x1f<marker>`：marker 是失败那一页的 marker，也就是上一页返回的 `NextMarker`，第一页失败时为单字段 `prefix`。**可自动补跑**：`-list-file <list_failed.txt>` 读这些行，把 `(prefix, marker)` seed 进 BFS 队列，`processPrefix` 从 marker 续页。
  - `parse_failed.txt` — `-list-file`/`-check-file`/`-backup-file` 输入解析失败（坏行/bkt 不匹配/whitespace-only 行/无效 `%XX` 转义）。写入整行原始内容。**不可自动补跑**，需人工修输入文件。
  - `list_parse_failed.txt` — **仅 mode=offset + S3 LIST**：multipart ETag 解析失败（服务端未实现 header / ETag 格式不符 / offset > Size）。根目录全局，行格式 `bucket\x1fkey\x1f<etag>`，ETag 是服务端返回的原样（就是没解析出来的那一个；行的写法同普通对象的结果行，不带 owner）。**喂回 `-check-file` 没有用**：行里没有 offsets，ETag 也不是普通对象的 ETag，读入时判成坏行、进 `parse_failed.txt`；要检查需人工补 part 边界（ETag 写成 `<md5>-<partcnt>`，后面跟上 offsets）。配套 `list_parse_failed.log`（根目录 slog，字段 `bucket/key/owner/size/etag_len/etag`，完整 ETag 无截断）。**与 mp.txt 的区别**：mp.txt 是 mode=0 主动关闭 / check-file 下没有可用 offsets 的未校验 multipart（HEAD 的 ETag 和行里不一样的多段对象也在这里：它的行里的 offsets 属于旧版本；行里的 offsets 放不进对象大小的多段行也在这里，见不变量 17）；list_parse_failed 是 mode=offset 下 ETag 本应解析但失败的对象。
  - **契约**：整个工具的行格式都基于 `\x1f`（ASCII Unit Separator）分隔（`bkt\x1fkey\x1f<etag>\x1foff...` / `prefix\x1f<marker>`），server 字段（key/prefix/marker/ETag）写入时 `escapeServerField`（S3 `encoding-type=url` 的编码规则，见不变量 22）、读取时 `QueryUnescape`，含 `\x1f`、`%`、`+`、`/` 的 key 都能逐字节往返。bucket 字段来自 CLI 不转义，offsets 是纯数字不转义。**对象行只有一种写法**（2026-11-30 起，用户要求每行带 md5）：第三个字段永远是对象的 ETag——普通对象 `bkt\x1fkey\x1f<md5>`，多段对象 `bkt\x1fkey\x1f<md5>-<partcnt>\x1foff0\x1foff1\x1f...`。检查失败的两个文件的行在 ETag 后面多一个 owner 字段（2026-12-19 起）：`check_failed.txt` 是 `bkt\x1fkey\x1f<md5>\x1f<owner>`，`mp_check_failed.txt` 是 `bkt\x1fkey\x1f<md5>-<partcnt>\x1f<owner>\x1foff0\x1f...`。owner 是对象的结果所在的目录名（没有可用的 owner 时是 `_unknown`），只有数字和字母，不转义。多段行的 owner 排在 offsets 前面：排在后面的话，只有一段的行带着 owner 时和没有 owner 的行分不开。读入时这个字段可有可无（结果文件的行没有），有就不能为空。读入时检查它：普通行的 ETag 必须是 32 位小写 hex，多段行的 ETag 必须是 `<md5>-<partcnt>`，并且 offsets 的个数等于 partcnt。行尾没有 ETag 的对象行是旧版本写的，不读：进 `parse_failed.txt`。要处理旧文件，用改动之前的二进制（根 `AGENTS.md` §4）。**为什么弃用 pipe `|`**：S3 key 可合法包含 `|`，旧 pipe 分隔会把含 `|` 的 key 静默错切。旧的 `invalid_keys.txt` 机制（拦截含 `|` 的 key）已整体移除——`\x1f`+转义让任何 key 都能往返，拦截成死代码。
  - **stats 字段**：`ParseFailed`（输入解析失败计数）、`ListParseFailed`（mode=offset ETag 解析失败计数）。summary 中 ModeListCheck 打 `list_parse_failed`，ModeCheckFile/ModeBackup 打 `parse_failed`。**无 `InvalidKeys`**——机制已移除，含 `|` 的 key 走正常路径。

5. **checker goroutine 绝不退出**：任何错误写 `check_failed`（普通对象）/ `mp_check_failed`（多段分段）后继续。若 checker 退出，`objCh` 无人消费，list worker 永久阻塞。

6. **`objCh` 永远会被关闭**：list 阶段保证（`listWg.Wait` → `close(objCh)`；无 seed 时显式 `q.Close()`）。

7. **Add-before-Push 顺序**（BFS 终止性）：在 push 新 subprefix 前 `inflight++`，否则 push 后 worker 消费完 inflight 已归零，新 subprefix 无人处理 → 永久挂起。改动 `lister.go` 的 `processPrefix` 时务必保留此顺序。子目录入队还在「登记这一页」之前，见不变量 20 的 ①。

8. **根 prefix 不特殊**：它和子目录一样是队列里的一个任务，由抢到它的 worker 带 delimiter 翻页；`main` 只负责 `lister.Seed(prefix)`（或 `-list-file` / `-resume-list` 的条目）。

9. **只有一种列法**：递归 BFS，带 `/` delimiter。2026-11-29 起没有列举模式配置项，也没有 start-after 参数；旧配置里残留的 `list_type` 会被忽略（配置解析不拒绝未知字段）。`S3API.ListPage` 的 `delim` 参数为此保留，工具侧恒传 `true`。

10. **worker 绑定节点与慢速模式**（2026-12-03 起；spec `docs/superpowers/specs/2026-12-03-static-nodes-slow-mode-design.md`）：没有节点池、没有换节点重试、没有后台恢复探测——worker 绑定一个节点整轮不换，失败的请求原样返回，连续失败的 worker 慢下来。
  - **绑定**：编号 `i` 的 worker 绑定 `endpoints[i % 节点数]`，`newWorker` 在启动时定死、整轮不换（并发度不变时每个 worker 一开始连的节点与旧的启动分配相同）；每个 worker 有自己的一个 client。失败的请求由 `S3Client` **原样返回给调用方**——不重试、不换节点（SDK 自己对同一次请求最多 3 次内部尝试仍在，见不变量 12），调用方照常写 `list_failed`/`check_failed`/`mp_check_failed`/`backup_failed`。归档上传输入清单的那个 client（`uploadBackupList`）默认绑定 `endpoints[check_concurrency % 节点数]`（`archiveNode`）；检查发现这个节点不应答时，改走检查确认应答的第一个节点（不变量 27）。
  - **两个配置项**（名字和默认值与 delete_marker_cleanup_tool 相同，同一份配置两个工具都能用）：`failure_threshold`（默认 3；不配或 0 取默认，负值启动报错）、`slow_mode_interval_sec`（默认 60；不配或 0 取默认，负值 / NaN / 无穷大启动报错）。
  - **什么算一次失败**：列举 worker——这一页的 LIST 请求出错、写进了 `list_failed.txt`；检查 worker——HEAD 或 GET 出错、写进了 `check_failed.txt` 或 `mp_check_failed.txt`；备份 worker——HEAD、读标签、读访问权限、中转或写访问权限出错、写进了 `backup_failed.txt`（读标签、读访问权限、写访问权限这三种 2026-12-24 起才有，见不变量 33）。**只有节点出故障才算失败**（用户 2026-12-03 定）：请求没有拿到 HTTP 应答（超时、连接被拒或被断开），或者应答是 5xx。拿到了 4xx 应答的不算：404（对象不在了）、403（没有权限）、400 这类都说明节点活着、只是拒绝了这一个请求，HEAD、GET、LIST 一样照常写失败文件，但 `slowModeErr` 把它滤成 nil、`runWorker`/`Lister.Run` 把 nil 当成功——所以 4xx 和一次成功一样会把连续失败次数清零。把 403 这类也算进去的话，一个前缀里连续 3 个被拒绝的对象就会让 worker 降到每个间隔一个请求，还会把一个正常的节点显示成被隔离。ETag 终验不通过、对象被改写进 `mismatch.txt`、坏行进 `parse_failed.txt` 也都不是失败（不是请求出错；前两者的请求都已应答，按成功算）。访问权限的应答正文是空的也不是失败（节点应答了，只是没有内容可写回）；2xx 但 SDK 自己的解析器不认的访问权限应答带着 2xx 状态码，同样按节点应答算（不变量 33）。成功一次，连续失败次数清零。**不发任何请求就落定的对象既不算失败、也不结束慢速模式**（2026-12-03 修复轮定）：空对象（Size 0）、没有分段边界的多段对象——`multipart_check_mode: 0` 下就是每个多段对象——照常落 `ok_objects.txt`/`mp.txt`，但节点没有被问到，把它们当成功会记一条谁也没证明的 `recovered` 行、让 `nodes_ok` 翻回去，普通对象与多段对象交替时更会把计数清零、永远进不了慢速模式；check/backup 的 `Handle` 对每条路径带 `nodeVerdict` 返回（`nodeUntested`/`nodeAnswered`/`nodeFailed`，`runWorker` 按 verdict 分流，`nodeUntested` 两者都不喂），`-check-file` 的行先 HEAD、HEAD 应答后的所有路径都算 `nodeAnswered`；列举 worker 每个目录必发 LIST、备份任务必先 HEAD，没有 untested 路径。上一项是这样的对象时，worker 取下一项之前不等（2026-12-03 实跑后改的，见下一条）：等待隔开的是请求，不是对象。
  - **慢速模式**：同一个 worker 连续失败达到 `failure_threshold` 进入；取下一项（检查/备份 worker 的下一个任务、列举 worker 的下一个目录）之前先等 `slow_mode_interval_sec` 秒再取。上一项没有发请求就落定的话，下一项之前不等——等待隔开的是请求，不是对象，所以这类对象全速通过，节点恢复后 worker 的下一个请求就能发现它（2026-12-03 实跑时补上的：这类对象挤在队伍前面时，每一项之前都等的 worker 取到的全是它们，节点恢复了也发现不了）。等待放在「取下一项之前」、不在处理一项之中——所以等待中的 worker 在进度行上显示为不忙（例如 `check_active=12/16`，而后面对象还在排队）；运行快结束时 worker 把这一次等待等完再退出，进程因此最多晚 `slow_mode_interval_sec` 结束。失败的原因见上一条：只有节点出故障（没有拿到应答，或 5xx）才算，4xx 不算。结束慢速模式的只有「节点应答过的请求」（成功或任何 4xx），见上一条的 `nodeUntested`。
  - **隔离是一个状态，不是一个动作**：每个节点记一个数（`nodeStatus` 的每节点计数）——绑定在它上面、此刻处在慢速模式的 worker 有几个；大于 0 这个节点就算**被隔离**。没有绑定任何 worker 的节点始终算正常（例如 list-only 模式下节点多于 `list_concurrency` 时，排在后面的节点没有列举 worker）。
  - **run.log 两行（带节点地址）**：节点上第一个 worker 进入慢速模式时记一行 `node <地址> isolated: worker <名字> failed <次数> times in a row (last error: <摘要>)`；最后一个离开慢速模式的 worker 成功时记一行 `node <地址> recovered: worker <名字> succeeded`。`<名字>` 是进度行上对 worker 的叫法（`check-3`、`list-0`、`backup-1`），`<摘要>` 来自 `errorSummary`（如 `503 ServiceUnavailable`）。两行带时间、经 `log` 包进 run.log，`grep isolated run.log` 或直接搜地址都能找到。
  - **进度行 `nodes_ok`**：各 worker 池之后、`q=` 之前打 `nodes_ok=<正常数>/<总数>`（例 `nodes_ok=2/3`），四种运行模式都打，只给个数、绝不写节点地址（地址在上面两行日志里），见不变量 28。
  - **所有节点都被隔离时**：没有特殊规则，进程不卡死、也不自己退出——每个 worker 仍每 `slow_mode_interval_sec` 秒取一项去试，失败的写进失败文件（默认并发下每分钟约 8 个目录进 `list_failed.txt`、16 个对象进 `check_failed.txt`）；任何一个节点恢复后，它上面的 worker 下一次尝试成功即恢复全速；节点一直不恢复时，队列按这个速度逐项写进 `list_failed.txt`，队列空了进程正常结束，之后用 `-list-file` 补跑这些目录。停摆时间长可以杀掉进程、等集群恢复后用 `-resume-list` 续跑（回到最近一份快照，最多重做一个 `list_checkpoint_interval_sec` 的工作量）。
  - **回归钉**（本计划新增，`slowmode_test.go` 为主）：计数与等待 `TestSlowModeWaitsOnlyOnceItHasFailedEnoughInARow`、`TestSlowModeOneSuccessEndsIt`、`TestNewSlowModeIsOffWithoutAThreshold`；节点表与日志 `TestSlowModeLogsTheNodeWhenItIsIsolatedAndWhenItRecovers`、`TestNodeStatusCountsEachNodeOnItsOwn`、`TestNodeStatusLogsOnceWhenWorkersOnOneNodeEnterTogether`、`TestErrorSummaryNamesTheStatusOrTheText`；404 与慢速模式判定 `TestSlowModeErrCountsOnlyNodeFaults`、`TestRunCheckWorkerRefusedRequestsDoNotSlowTheWorker`；三种 worker 的循环 `TestRunCheckWorkerSlowsDownAfterFailuresInARow`、`TestRunCheckWorkerOneSuccessEndsTheSlowMode`、`TestRunCheckWorkerA404RestartsTheFailureStreak`、`TestRunCheckWorkerCountsAFailedMultipartObjectOnce`、`TestRunCheckWorkerAnObjectWithoutARequestKeepsTheSlowMode`、`TestRunCheckWorkerObjectsWithoutARequestDoNotRestartTheStreak`、`TestRunCheckWorkerInSlowModeWaitsOnlyBeforeARequest`、`TestRunBackupWorkerSlowsDownAfterFailuresInARow`、`TestRunBackupWorkerOneSuccessEndsTheSlowMode`、`TestListerRunSlowsDownAfterFailedListingsInARow`、`TestListerRunA404RestartsTheFailureStreak`；Handle 每条路径的 verdict `TestCheckerHandleReturnsOnlyTheErrorThatPutsTheWorkerInSlowMode`、`TestBackupCheckerHandleReturnsOnlyTheErrorThatPutsTheWorkerInSlowMode`；配置 `TestLoadConfig_SlowMode`、`TestPrintConfigNamesTheSlowModeSettings`（config_test.go）；进度行与绑定 `TestProgressLineNamesTheNodesThatAreNotIsolated`（progress_test.go）、`TestNewWorkerBindsEachWorkerToTheNextNode`（main_test.go）；请求失败原样返回 `TestS3ClientReturnsAFailedRequestAsItCame`（s3client_test.go）；完整 `run()` `TestRunScanReportsTheIsolatedNode`、`TestRunCheckFileEndsWhileItsWorkerIsInSlowMode`。

11. **性能优先但可读**：HTTP keep-alive（注入 aws client 的 `http.Transport` 自带连接池，不要自建）、`bufio.Writer` 64KB、合理 channel 容量、避免 per-obj 分配。**但**任何"复杂难读"的优化（手写内存池、unsafe、lock-free 结构）需先向用户请求确认，不要直接写。见 `memory/performance-vs-readability.md`。

12. **LIST 只走 V1（marker 翻页）**：`S3Client.listPageOnce` 发一次 `s3.ListObjects`（V1）请求，`marker` 参数原样进请求的 `Marker`，第一页不带。响应截断时 `next` 取 `NextMarker`；没有 `NextMarker`（无 delimiter）时回退到最后一个 Contents key；两个来源都在出口解码（见不变量 22）。不截断时 `next` 为空，caller 停止。caller（lister）只需把 `next` 喂回下一次 `ListPage` 的 `marker`；`listResult{contents, commonPrefixes, next}` 是这一次调用的输出。`TestListPageSendsOnlyTheV1Request` 钉住 wire 上的请求形状：带 `marker`、`prefix`、`delimiter`、`max-keys`，第二页的 `marker` 是上一页的 `NextMarker`。对着真实服务端逐页翻完一个前缀由 `TestScanPagesWithV1RealS3` 钉着（§7.3）。`S3Client.api` 是 `awsS3API` 接口（非 `*s3.Client`）以支持测试注入。aws SDK 所有 API 带首参 ctx——本工具没有任何路径取消它，调用方一律传 `context.Background()`；LIST、HEAD、GET 都没有自己的超时，只受 `response_header_timeout` 约束（transport 级，默认 30s，0 = 不限时；2026-12-02 起 HEAD 和 GET 原有的 30 秒 ctx 超时已删，`TestReadsCarryNoTimeoutOfTheirOwn` 钉住「读请求的函数里不许再出现 `WithTimeout`」；2026-12-24 起读标签、读访问权限、写访问权限这三个请求也没有自己的超时，同一个测试的检查范围加了它们）；上传侧的调用另有自己的（`AbortMultipart` 30s、`CompleteMultipart` 5 分钟、`PutObjectLocal` 30 分钟）。节点不应答时 SDK 先自己尝试 3 次、每次到 `response_header_timeout` 被切断，之后报错原样返回给调用方。回归钉 `TestListPageTimesOutOnANodeThatNeverAnswers`、`TestHeadAndRangeGetTimeOutOnANodeThatNeverAnswers`）

13. **多段分段检查的失败分流**（mode=1 与 -check-file 共用路径）：分段 RangeGet 报错走 `mp_check_failed` 路径（`WriteMpCheckFailed` + `IncrMpCheckFailed`），**不走** `check_failed`。任一段命中 chunk-signature 即视为整段对象损坏，写 `<ownerID>/corrupted_mp.txt` 并 `IncrCorruptedMp`（同时**不** `IncrOkMp`）。干净的多段对象 `IncrOkMp`，主扫描仅 `is_multipart_success_log=true` 时写 `<ownerID>/ok_mp.txt`（与普通对象的 `is_success_log` 独立，互不影响）；`-check-file` 恒写（见不变量 17）。**ok_mp.txt 行格式同 corrupted_mp.txt**（`WriteMultipartOk(ownerID, key, etag, offsets)` 接收 task.ETag 和 task.Offsets）：`bkt\x1fkey\x1f<md5>-<partcnt>\x1foff...`。**corrupted_mp.txt 行格式**：`bkt\x1fkey\x1f<md5>-<partcnt>\x1foff0\x1foff1\x1f...`（对象的 ETag，再是真实 part 边界；文件可直喂 -backup-file/-check-file）。**mp_check_failed.txt 行格式**：`bkt\x1fkey\x1f<md5>-<partcnt>\x1f<owner>\x1foff0\x1f...`（`WriteMpCheckFailed(task.OwnerID, key, etag, offsets)` 接收 task.ETag 和 task.Offsets），是 corrupted_mp.txt 的行在 ETag 后面多一个 owner 字段，同样可直喂 -backup-file/-check-file 补跑。**check_failed.txt 行格式 `bkt\x1fkey\x1f<md5>\x1f<owner>`**（`WriteCheckFailed(task.OwnerID, key, etag)` 内部拼 bucket、转义后的 key、转义后的 ETag 和 owner 目录名），是普通对象行多一个 owner 字段，可直喂补跑（不需要 Size：check-file 会 HEAD 重取，backup 中转也会 HEAD）。**行里的 ETag 是哪一刻的**：主扫描是 LIST 返回的（offset 模式下是去掉 offsets 的 `<md5>-<partcnt>`）；`-check-file` 是 HEAD 返回的，也就是对象现在的 ETag；HEAD 失败时是输入行带来的（`task.LineETag`），所以写出来的失败行仍然读得回。**失败行带 owner**（2026-12-19 起，用户要求）：补完时的重查读的是这两个文件，行里没有 owner 时重查的结果被写进了 `_unknown/`。现在 `-check-file` 按行里的 owner 写结果，行里没有 owner 的写到 `_unknown/`。这两个文件本身在根目录，不按 owner 分目录。

14. **统计字段命名**（display name / Go 字段）：`list_obj` (`ListedObjects`) / `list_mp` (`ListedMp`) / `list_all` (`ListedAll=list_obj+list_mp`) / `ok_obj` (`OkObjects`) / `corrupt_obj` (`CorruptedObjects`) / `ok_mp` (`OkMp`) / `corrupt_mp` (`CorruptedMp`) / `list_failed` (`ListFailed`) / `list_parse_failed` (`ListParseFailed`，mode=offset ETag 解析失败计数) / `check_failed` (`CheckFailed`) / `mp_check_failed` (`MpCheckFailed`) / `journal_snapshot_failed` (`JournalSnapshotFailed`，这一轮写 journal 快照失败的次数，第一份和最后一份失败也算；只有写快照的两个桶模式输出，0 也输出) / `read` (`ReadLines`，文件输入模式的累计已读输入行数，每读一行 +1 含坏行；**不统计总行数**——预扫描整个输入文件不值得)。**关键语义**：`ok_mp` 只在 `multipart_check_mode!=0` 且通过分段检查时 +1；mode=0 时多段对象只计 `list_mp`，**不**计 `ok_mp`——未校验不能谎称干净（mode=1 的 list_parse_failed 回落对象同理只计 `list_mp`）。`is_check=false`（list-only）时 `ok_obj`/`corrupt_obj`/`ok_mp`/`corrupt_mp`/`check_failed`/`mp_check_failed`/`list_parse_failed` 全部为 0，summary 不输出这些字段。**无 `invalid_keys` 字段**——`invalid_keys.txt`/`InvalidKeys` 已整体移除（`\x1f`+转义让任何 key 都能往返，拦截成死代码）。**耗时只记周期内的**（2026-12-02 用户要求：所有模式下 LIST 和 GET 都只记周期内的耗时，不记从运行开始累计的，累计的数字没有意义）：进度行里的耗时字段按请求类型命名，值都是当前周期内（`latency_window_sec`，默认 60 秒）已返回请求的平均耗时和最长耗时，每过一个周期清零重算；周期内还没有请求返回时是 `0.00`。LIST 是 `list_avg_ms`/`list_max_ms`，只在扫描模式（list+check、list-only）的进度行上；GET 是 `get_avg_ms`/`get_max_ms`，在扫描模式和 `-check-file` 的进度行上（`-backup-file` 的进度行只有 `get_avg_ms`，而且恒为 0：这个模式不发探测用的 RangeGet；它现在会发 `GET ?acl`，HEAD 报了标签个数时还有 `GET ?tagging`，这两种请求不计入 `get_calls`，也不计入耗时）。**`list_avg_ms` 和 `get_avg_ms` 这两个名字的含义变了**：2026-12-02 之前它们是从运行开始累计的平均值，现在是周期内的平均值。**所有模式的汇总都不打请求耗时**，只有请求次数（`list_calls`、`get_calls`）。汇总的第一行另带 `total_sec`：从这一轮开始到打印汇总经过了多少秒（`main.go` 在打印汇总前用 `Stats.SetTotalDuration` 设置），它是整轮运行的时长，不是请求的耗时。此前的 `latency_avg_ms`/`latency_max_ms`，以及汇总里的 `avg_latency_ms`、`list_total_sec`、`get_total_sec` 都已删除，代码里不再累计任何请求耗时。一个样本是一次调用的耗时，报错的调用也算（失败的请求原样返回、没有第二次调用，一次调用就是一个样本）。LIST 和 GET 的耗时各由一个 `LatencyTracker` 保存（`stats.listLatency`、`stats.getLatency`，见不变量 25）。

15. **进度行与 summary 按 `RunMode` 输出指标集**：`ModeListCheck`/`ModeListOnly` 用 list/check 全量字段；`ModeCheckFile`（-check-file）打 `read=X` + `ok_obj/corrupt_obj/ok_mp/corrupt_mp/check_failed/mp_check_failed`（该模式重查普通+多段两种对象）；`ModeBackup`（-backup-file）打 `read=X` + `backup_ok/backup_failed/backup_mismatch`。文件输入模式**不**输出 `list_all`/`list_calls`/`list_obj` 等 list 指标——无 S3 LIST，全是 0 噪声；也不输出 `journal_snapshot_failed`，文件输入模式不写快照。进度行由独立的 ticker 每 `progress_interval_sec` 打一行，另带 `(rate=N/s)`、各 worker 池的活跃数和行尾的 `q=`（见不变量 28）。`q=` 只报**工作排队**的两处：`q=pfx:N obj:N`（等列举的目录数、等检查的对象数）；文件输入模式没有目录队列，只有 `q=obj:N`。**不再报各个结果文件 writer channel 的长度**（2026-12-02 起：旧的 `cor_obj`/`ok_o`/`ok_mp`/`cor_mp`/`lf`/`cf`/`mcf` 和 backup 的 `lf`/`bok`/`bfail`/`mm` 都去掉了，`Output.ChannelSnapshot`/`BackupChannelSnapshot` 已删）。

16. **探测矩阵与 regex 分流**（见 §1.1 故障背景的三类 streaming 类型）：`chunkSigRe` = `^[0-9a-fA-F]{1,10};chunk-signature=[0-9a-fA-F*]{32,256}\r\n`（`^` 锚定：分片头只在对象或 part 的第 0 字节才算命中，探测窗口中间出现同样的文本是对象数据、不算。探测窗口都从对象或 part 的起点开始读，真实的分片头一定落在第 0 字节；行尾 `\r\n` 是 RFC 7230 chunked 强制的 CRLF，AWS SDK 全程用 `\r\n`。签名的位数不写死：SigV4 的分块签名是 HMAC-SHA256 的 64 位十六进制，2026-12-10 之前正则写的是 `{64}`；分块还可以用 SigV4a 签名（`STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD`、`-TRAILER`），AWS SDK for .NET 把这种签名写成十六进制并用 `*` 补齐到 144 个字符，所以签名一栏是 32 到 256 个十六进制字符或 `*`；长度一栏最多 10 位，因为一个分块小于一次上传的上限 5 GB（9 位十六进制），.NET 还把长度写成大写。回归钉 `TestChunkSigRegex`、`TestCheckerHeadProbeHoldsALongChunkHeader`、`TestCheckerMultipartPartHeadHoldsALongChunkHeader`）；`trailerRe` = `0\r\nx-amz-checksum-[a-z0-9]+:[^\r\n]*\n?(?:\r\n){2,}$` 抓 STREAMING-UNSIGNED-PAYLOAD-TRAILER 的对象尾 trailer marker（值后面的 `\n` 可选。AWS 用户指南「在 Amazon S3 中检查数据上传的对象完整性」（`checking-object-integrity-upload.html`）的「Trailer chunk format」一节给了两种写法：`0\r\nx-amz-checksum-crc32:YABb/g==\n\r\n\r\n`，以及值后面直接跟 `\r\n\r\n`，并注明 `\n` 的使用因客户端而异——minio-go 的未签名上传带这个 `\n`，aws-sdk-go-v2 和 botocore 不带。2026-12-10 之前正则只认后一种：带 `\n` 的对象以 chunk 长度行开头、读了尾部却匹配不上，被判干净写进 `ok_objects.txt`。同一天加了结尾锚：标记后面必须是 2 个以上的 `\r\n` 直到末尾——marker 是上传的结尾，所以也是对象的结尾；该指南的 Example 1 在 trailer chunk 之后还单列了一个 `\r\n`（"Every chunked upload must end with a final CRLF"），而三个 SDK 都不写这一个，所以个数不设上限。标记后面还有别的字节就是对象数据，不算损坏（探测窗口中间出现同样文本的误判因此消失）。指南只写了值后面一个 `\n`；多个 `\n`、或用 `\n` 当行尾的写法，指南和 SDK 都没有，不认。回归钉 `TestTrailerRegex`、`TestTrailerRegexMatchesEveryDocumentedEnding`、`TestCheckerSinglePutTrailerEndedByALineFeed`、`TestCheckerSinglePutMarkerNotAtTheEndIsClean`；签名带 trailer 的结尾带不带 `\n` 都不匹配，仍由 `chunkSigRe` 在对象开头抓。unsigned 变体段首是弱特征 `<hexlen>\r\n`，不能当判据，判损坏**只能**靠 trailerRe；`chunkSizeLineRe` = `^[0-9a-fA-F]+\r\n` 不作判据，只作 trailerRe 的前提：尾部标记只有在对象以 chunk 长度行开头时才算损坏；algo 用 `[a-z0-9]+` 而非枚举，防未来 AWS 新算法漏判；不要求前导 `\r\n`——空对象 payloadSize==0 无前导 `\r\n`，要求会漏判空对象）。**regex 按 task 形状分流**：单次 PUT（`IsMultipart=false`）由 `probeSinglePut` 判定，规则是开头命中 `chunkSigRe`，或者对象以 chunk 长度行开头且尾部命中 `trailerRe`（单次 PUT trailer 上传能落盘，trailerRe 必须守护）；多段（`IsMultipart=true`）→ **仅 `chunkSigRe`**（多段 trailer part 不落盘，私有存储报错，见根 `AGENTS.md §1`；多段 part 只可能是普通 PUT 或 `STREAMING-AWS4-HMAC-SHA256-PAYLOAD`，段首都有 `;chunk-signature=`）。多段的 `matchFunc(task, probes, pat)` 负责把锚点对到每个 part 的起点：每 part 一次探测的计划里，探测从该 part 的段首开始读，锚点就是 body 的第 0 字节；多段对象小到走 (a) 的一次全读时，所有 part 的段首都在同一个 body 里，按 `task.Offsets` 逐个起点匹配。**三条正则可由配置替换**（2026-12-10 起）：`chunk_sig_regex` / `trailer_regex` / `chunk_size_line_regex`，Go regexp 语法；不写或写空串用上面的内置值（`defaultChunkSigPattern` / `defaultTrailerPattern` / `defaultChunkSizeLinePattern`），编译不过启动报错。`LoadConfig` 调 `compilePatterns` 校验，`chunkSigRe` / `trailerRe` / `chunkSizeLineRe` 是本文档对这三条规则的叫法，也是代码里那一组正则的三个字段名（`corruptionPatterns`；2026-12-10 之前它们是三个包级变量）。`LoadConfig` 只编译一份，留在 `Config` 里（`cfg.corruption`），一轮运行就这一份：每个 `Checker` 和配置快照用的都是 `cfg.patterns()` 返回的它，所以搜这三个名字能找到这一组实例的定义和全部使用处。多个协程共用一组 `*regexp.Regexp` 是安全的（Go 的 `regexp` 包注明只有 `Longest` 这类修改配置的方法不能并发调用，本工具不调用它们）。`runProbes` / `probeSinglePut` / `matchFunc` 多带一个 `pat *corruptionPatterns` 参数。不经 `LoadConfig` 构造的 `Config`（测试）没有这一份，`cfg.patterns()` 每次调用现编译。配置快照打印生效的三条正则。替换后 `chunkSigRe` 的 `^` 锚定、`trailerRe` 的结尾锚都不再自动补，原样使用。回归钉 `TestLoadConfig_CorruptionRegexes`、`TestCheckerUsesTheConfiguredRegexes`、`TestPrintConfigNamesTheCorruptionRegexes`、`TestARunSharesOneSetOfRegexes`。**list-check 与文件检查模式（-check-file）共用 `runProbes`**（返回 `probeClean` / `probeCorrupted` / `probeFailed` 三态，调用方各自 routing：checker.go verify 写 corrupted/check_failed/ok_*；backup.go **不再探测**——见不变量 18）。`runProbes(ctx, ...)` 的 ctx 由调用方传入——`Checker` 传 `context.Background()`，进程内没有任何路径取消 in-flight 探测。`buildProbesStatic(task, threshold)` 是包级函数（threshold 从 cfg 传入，runProbes 无 cfg 依赖），按 task 形状产出探测计划：(a) `Size==0` 在 `Handle` 短路（不请求）：空对象没有字节，不可能有分帧残留，判干净——普通对象记 `ok_objects`，带 offsets 的多段对象记 `ok_mp`（行带 ETag+offsets）；没有 offsets 的多段对象不走这条短路，仍由 `verify()` 记为未校验（`mp.txt` / `list_parse_failed.txt`）。对空对象发 Range 请求会得到 416（起点 0 已超出对象大小；终点超出不报错，所以非空的小对象照常探测），修复前空的多段对象因此每一轮都落 `mp_check_failed`、重试也清不掉（2026-11-27 在本地 minio 上复现并验证）；`0<Size<=whole_object_probe_threshold` → 单次 `RangeGetAt(0, thr)` 全读，1 请求（单次 PUT 按 `probeSinglePut` 判定，多段按 `matchFunc`）；(b) 单次 PUT `Size>thr` → head@0(256B，`chunkHeadWindow`)：命中 chunkSigRe 即损坏；head 不以 chunk 长度行开头 → 判干净，tail 不读（1 请求）；以 chunk 长度行开头 → 再读 tail@Size-128(128B，`trailerWindow`) 抓 trailer marker（2 请求）。**开头读 256、尾部读 128**（2026-12-10 起，此前两处都是 128）：开头要装下整个分块头——.NET 写出的 SigV4a 分块头是 168 字节，长度 10 位时 173 字节，读 128 字节时头在签名中间被截断、结尾的 `\r\n` 读不到，对象被判干净；尾部找的是不带签名的 trailer 标记，AWS 用户指南列出的五种校验算法里最长的是 sha256 的 76 字节，128 够用。回归钉 `TestCheckerTailProbeReads128Bytes`。(a) 与 (b) 是同一条规则，依据：服务端把请求体原样落盘，unsigned-trailer 的 body 一定以 chunk 长度行开头，其他 head 的对象尾部不可能是它的 trailer；(c) 多段 N part `Size>thr` → **每个 part offset 一次探测 `[off_i, off_i+256]`(256B) = N 请求**（多段只跑 chunkSigRe，它匹配段首 `;chunk-signature=`；每个 part 段首由自己的探测覆盖，无 tail probe——读末段段尾永不命中）。探测 length 按 Size clamp（`min(Size, off_i+256)`）。任一探测命中即 early-exit 判 corrupted（普通→`corrupted_objects.txt`，多段→`corrupted_mp.txt` 带 offsets），不变量 13 的失败分流与行格式不受影响。`whole_object_probe_threshold=0` 与不配相同，取默认值 1024。

17. **文件检查模式（-check-file）的 HeadFirst：HEAD 之后先比 ETag**：输入行带 ETag 但不带 Size，而且行里的 ETag 是写这一行时对象的（`parseCheckFileLine` 把它放进 `VerifyTask.LineETag`）；`parseCheckFileLine` 返回 `HeadFirst=true`，`Checker.Handle` 检测 `HeadFirst` 先 `HeadObject(c.ctx)` 填充 ETag/Size，**拿到的 ETag 先和行里的比**（2026-11-30 用户要求；行描述的是写它时的对象，此后对象可能被改写）。**一样**：对象还是行写的那个，行里的 offsets 就是它的分段边界，逐段探测——前提是它们放得进 HEAD 给的对象大小（每个 offset 都小于大小，一段至少 1 字节）。放不进（2026-12-01 起核对；`mp.txt`、`list_parse_failed.txt` 的行靠人工补 offsets，会填错）：不探测，和下面「不一样、现在是多段对象」一样记 `mp.txt` 不认干净，run.log 记一行（`check-file: the row's offsets do not fit the object …`，带 key、大小和行里的 offsets）；此前会按放得进的 offsets 探测，第一段干净就把损坏的对象写进 `ok_mp.txt`（`TestRunCheckFileOffsetsBeyondSize` 钉住）。大小为 0 的对象不核对。**这个核对只抓得住「超出大小」**：offsets 填错了位置但在大小以内，工具分不出来，照它们探测。**不一样**：对象被改写过，按它现在的样子处理，行里的 offsets 不再用——现在是普通对象 → 按 head+tail 探测（结果路由到普通对象文件）；现在是多段对象 → 没有属于它的 offsets，`verify()` 路由 `mp.txt` 不认干净（无边界无法逐段验证），任何 `multipart_check_mode` 下都如此——`verify()` 按 `Output` 是否开了 `list_parse_failed.txt` 分流，该文件只在主扫描的 offset 模式开启。被改写的对象都在 run.log 记一行（`check-file: rewritten since its row was written …`，带 key 和两个 ETag）。行里的类型和 HEAD 对不上时 ETag 必然也不一样，所以原来按类型分流的「漂移」规则被这一条包含。**HEAD 失败按行声明的类型分流**（HEAD 失败时行是唯一信息源）：普通行 → `check_failed`，多段行 → `mp_check_failed`（保留 offsets）。**若不 HEAD**：`buildProbesStatic` 的 `if task.Size > 0` 门会跳掉 tail 探测，段尾 trailer marker 静默漏判（历史 bug）。list-check 模式不设 `HeadFirst`：S3 LIST 已带 ETag/Size，无需再 HEAD。-check-file 是 mixed 格式（`parseCheckFileLine` 委托 `parseMixedLine`，与 -backup-file 同一解析器）。**成功与失败都记录**：`ok_objects.txt` / `ok_mp.txt` 恒写，不受 `is_success_log` / `is_multipart_success_log` 控制（两个开关只管主扫描和扫描运行补完时的重查）——每一行输入都要留下结果行，与失败文件、备份模式一致。门控在 `Output`：`Checker` 无条件调用 `WriteSuccess` / `WriteMultipartOk`，由 Output 按模式和开关决定是否落盘。**输入读不出来即失败**（`-backup-file` 同）：输入文件打不开或读取中途出错不是坏行，不进 `parse_failed`。读取中途出错时，已读入的行照常处理、汇总照常打印，然后 `runCheckFile` 返回该错误，进程退出码为 1。文件打不开时失败得更早：复制清单那一步就报错，不处理任何对象、不打印汇总，退出码 1（不变量 30）。没有这一条时，一轮 `read: 0`、失败文件全空的运行会被「失败文件为空即收敛」读成已完成。

18. **backup 模式不探测损坏**（`-backup-file`）：`BackupChecker.Handle` = HEAD → ETag 门（mismatch）→ 读标签、读访问权限 → 中转 → ETag 终验 → 写访问权限（后三步带的元数据见不变量 33）。**不调用 runProbes**——输入列表是检查阶段的产物（corrupted_objects/corrupted_mp 跨轮并集），是否损坏已判定，备份只保存对象（字节和元数据；不因"干净"跳过；`backup_skipped_clean` 全链路不存在，勿加回）。ETag 门（2026-11-30 用户要求，从「类型一致」加严为「HEAD 的 ETag 必须等于行里的」）：行里的 ETag 是检查时那个对象的，HEAD 给出别的 ETag 就是对象在写这一行之后被改写过，现在的不是检查判为损坏的那个，不能以它的名义备份（类型对不上只是其中一种，ETag 必然不同）。`mismatch.log` 记 `line_etag`、`head_etag` 和原因。mismatch.txt 行可直喂 `-check-file` 重查当前状态。HEAD 保留是必须的：中转需要 Size，ETag 终验需要源 ETag，备份对象要带的八项内容信息和「有没有标签」也来自这次 HEAD。`BackupChecker` 不持 ctx，中转不可中止：进程被杀时（Ctrl-C / kill 与 kill -9 相同），未完成的 multipart upload 会遗留在备份桶，见 §7.6。**备份对象带着源对象的元数据**（2026-12-24 起）：八项内容信息和标签在上传请求里带上，访问权限在上传之后用 PutObjectAcl 原样写回；读不到源对象的标签或访问权限的对象不备份字节，记 `backup_failed.txt`。细节、三个新的 `stage`、两个中间件和「不做读回核对」见不变量 33。

19. **失败文件即断点，不拦截信号**（断点续传的总体设计；设计文档 `docs/superpowers/specs/2026-11-27-remove-signal-handling-design.md`）：
  - **架构原则**：不做 per-object done-set（十亿级对象的逐对象记账是写放大灾难；probe 幂等；LIST 天然带 marker；append-only 文件 + 每轮新时间戳目录构成检查点。例外是三个 checkpoint：`list_checkpoint.txt`，每个未完成的目录一行，见不变量 20；check-file 模式和备份模式各一个行号，见不变量 30、29）。**每个失败文件有且仅有一个补跑入口**：`list_failed.txt` → `-list-file`；`check_failed.txt`/`mp_check_failed.txt`/`mismatch.txt` → `-check-file`（循环喂回至收敛）；`list_parse_failed.txt` → 人工补 offsets（行里有 key 和服务端返回的原始 ETag，没有 offsets；不补就直接喂 `-check-file` 会进 `parse_failed.txt`）；`backup_failed.txt` → `-backup-file` 自喂；`parse_failed.txt` → 人工；`mp.txt` → 人工补 offsets（同上：不补 offsets，行读不回来）。跨轮逻辑结果 = 各 run 目录并集（`sort -u` 去重），收敛判据 = 最新一轮失败文件为空。check-file 和备份的续跑是例外：续跑不会重试 checkpoint 之前的失败行，所以被杀过几次，就有几个目录的 `check_failed.txt`、`mp_check_failed.txt` 或 `backup_failed.txt` 要各自重试（不变量 30、29）。
  - **进程不拦截任何信号**：没有 `signal.Notify`，Ctrl-C / kill / kill -9 效果相同——立即终止，不执行任何收尾代码（不刷输出缓冲、不写 journal 的最终检查点、不打印汇总）。没有“优雅停机”这一档；续跑能力只来自三样 checkpoint：扫描的 `list_checkpoint.txt`（`-resume-list`，不变量 20）、check-file 模式的 `check_checkpoint.txt`（`-resume-check`，不变量 30）和备份模式的 `backup_checkpoint.txt`（`-resume-backup`，不变量 29）。
  - **被杀之后怎么续跑**：S3 扫描由 journal 兜底（不变量 20）——损失 ≤ 一个 checkpoint 间隔（`list_checkpoint_interval_sec`，默认 1800 秒，即 30 分钟的工作量），恢复入口：一次扫描运行用 `-resume-dir <运行目录>`（对每个没做完的桶自动决定接着扫、重试还是从头扫，见不变量 31），只接着扫一个桶时用 `-bkt <桶名> -resume-list <桶目录>`；check-file 模式和备份模式由各自的行号 checkpoint 兜底（`-resume-check`，不变量 30；`-resume-backup`，不变量 29），最多各重做一个间隔（`check_checkpoint_interval_sec`、`backup_checkpoint_interval_sec`，默认都是 60 秒）里处理的行。已写管线的尾部丢失由 writer 周期 Flush 兜底（`outputFlushInterval`=3s，见 §6）：被杀时每文件最多丢最后 ≤3s 的行，末行可能是半行（含失败文件即补跑输入本身）。**半行不会和后面的行连在一起**：下一次向这个文件追加的执行打开它时，文件不以换行结尾就先写一个换行（`openAppend`），半行成为单独的一条短行。抄进清单的半行由读行的代码送进 `parse_failed.txt`，它后面的行照常处理；它开头的对象在那次执行里重新处理，后面有完整的行。回归钉 `TestBackupOutputStartsANewLineBehindAHalfRow`、`TestOutputStartsANewLineBehindAHalfRowOfAnOwnerFile`、`TestBackupOutputAddsNoNewLineWhereNoneIsNeeded`。结果文件平时不 fsync（周期 flush 只防进程被杀）；每次 journal 快照时由 `Output.FlushAndSync` 把结果文件刷盘并 fsync，快照文件自己也是 fsync 之后才改名。这是整机断电之后续跑不漏检的保证（不变量 20）。

20. **journal：kill -9 / 整机断电后的断点续跑**（`journal.go` 写、`journal_resume.go` 读，spec `docs/superpowers/specs/2026-11-28-overwrite-journal-snapshot-design.md`；思路讲解见 §8）：
  - **启用条件**：扫描类的运行——全新扫描、`-list-file` 轮、`-resume-list` 轮都记账（`-check-file`、`-backup-file` 的运行不写快照）（`-list-file` 轮同样长跑、同样会被 kill）。`list_checkpoint.txt` 落输出目录根，每次快照**整体覆盖**上一份，不再追加；恢复后写新时间戳目录的新 journal（`output_dir_timestamp=false` 时续跑轮的 journal 路径和被杀轮是同一个文件，所以快照循环要等种子读完才启动，见下面顺序不变量 ⑤）。
  - **文件是某一时刻的完整状态**：三种行（`\x1f` 分隔，server 字段——前缀和 marker——`escapeServerField` 转义（规则见不变量 22），字段规则不变；根前缀写成空字段）：`discovered\x1f<前缀>`（这个目录没做完，要从头列）/ `cursor\x1f<前缀>\x1f<marker>`（这个目录没做完，要从 marker 开始列）/ `listed\x1f<前缀>\x1f<起始 marker>\x1f<结束 marker>`（`<前缀>` 从起始 marker 开始的那一页已经列过；结束 marker 是这一页返回的下一页 marker，为空表示这一页是最后一页）。每个目录**自己的那一行**（`discovered` 或 `cursor`）通常只出现一次（同一个目录一轮里被列两次时会同时有队列里的行和在途的行，见 §8.7）；`listed` 是引用同一个目录的附加行，每个「已经列过、而游标还没越过」的页一行——这一页的对象还没全部检查完，或者它前面还有一页没检查完；一个目录通常 0 到两三行。文件里先是队列里的目录（按队列顺序），然后是每个在途目录（已被 worker 取走、还没做完的目录；按前缀排序）自己的那一行，紧跟它的 `listed` 行。整个文件是同一时刻的状态，**没有「以最后一行为准」**。旧格式的 `done` 行解析报错（`unknown journal verb "done"`），不做兼容、不迁移（根 `AGENTS.md` §4）。
  - **"完成"的语义**（正确性核心，不变）：目录的某页"完成" = 该页**全部**对象的结果行已推入输出 channel——不是"列举过"、不是"发射过"。页的待终态计数在 `ListPage` 成功时按 `len(objs)` **整页一次性登记**（`RegisterPage`，只上报了一部分对象时该页永远不算完成 → 游标停在它前面）；`Terminal` 由 checker `Handle` 的 **defer** 上报（体 = 结果行已推 channel）；list-only 分类即终态；没有对象的页在登记那一刻就完成。一个目录"做完" = 翻页结束（`MarkPaginationDone`）且每一页都完成；做完的目录**立刻**从进度表删除，不等写盘（每份快照写的都是当前的全部状态，没有需要事后核销的东西）。LIST 失败的目录到不了 `MarkPaginationDone`，留在进度表里，每份快照都写它、续跑时会重列（它的补跑入口仍是 `list_failed.txt` + `-list-file`）。
  - **顺序不变量**（违反任意一条 = 漏检、重复或死锁）：
    ① **页上的子目录先入队，再登记这一页**（`processPrefix` 的顺序：子目录入队 → `RegisterPage` → 推对象）。快照里只要写了「这一页已经列过」（`listed` 行），或者游标已越过这一页，它的子目录就必须已经在队列里，否则续跑跳过它们，整棵子树漏掉。没有对象的页在登记那一刻就完成，所以「推完对象再入队」也不够：中间被快照，文件会记下这一页已列过，而子目录两边都不在。
    ② **取出即登记**：worker 从队列取走一个目录，就在 `Queue.Pop` 的回调里（`Lister.onStart` → `StartPrefix`）把它登记进进度表。回调在**队列锁内、条目离开队列之后**执行，快照也要先拿队列锁，所以快照看到的每个目录只有两种可能：还在队列里，或者已在进度表里——不存在「刚被取走、还没登记」的中间状态（否则这一刻的快照丢掉这个目录和它下面的一切）。加锁顺序固定为**先队列、后进度表**，进度表的其他操作不碰队列。锁住期间列举 worker 停在取目录或放目录那一步，检查 worker 不受影响（不碰队列锁）；进度行照常打印，因为 `Queue.Len` 读的是不加锁的计数器。
    ③ **一次快照的顺序**（`writeJournalSnapshot`）：锁外打开 `list_checkpoint.txt.tmp` → **锁队列** → 复制进度表（`Snapshot`）→ `Output.FlushAndSync`（排空输出 channel、刷盘、fsync 每个已打开的结果文件）→ 写行到临时文件 → fsync 临时文件 → 改名覆盖 `list_checkpoint.txt` → **解锁** → 关闭临时文件 → fsync 目录。「先复制进度表、后刷结果文件」：`Terminal` 在结果行推入 channel 之后才计数，复制到的每个完成都有对应的结果行在这次 flush 之前入队，刷完就在盘上，之后写出的游标才可信；反过来（先刷后复制），flush 期间落地的完成会进复制而它的结果行可能没被刷到，文件会声称这一页完成，续跑跳过一个没检查的页（`TestWriteJournalSnapshotCopiesTheTrackerBeforeFlushing`）。「结果文件 fsync 之后才写文件、临时文件 fsync 之后才改名、改名是最后一步」：文件出现时它依赖的结果行都已在盘上；断电后 `list_checkpoint.txt` 要么是完整的上一份、要么是完整的新一份，读的人永远看不到半份。目录 fsync 放在解锁之后：它只让改名在断电后也生效，失败只记日志（快照已经在位，丢的只是这次改名，退回上一份完整的）。
    ④ **`journalRun.Stop()`（同步等最后一份快照写完）必须在 `out.Close()` 之前**——`FlushAndSync` 要靠 writer goroutine 应答，Close 之后它们已退出，调用会永久阻塞（§9.1 N1）。
    ⑤ **快照循环和列举 worker 都在种子之后启动，第一份快照同步写**（`StartJournalCheckpoints` 先同步写一份再起循环，`run` 这才 `startListWorkers()`）。第一份同步写，种子当场落盘，不等第一个 tick。循环不能早于种子启动：它启动即写的那份空快照会在 `-resume-list` 要读的快照还没读完时把它覆盖掉（`output_dir_timestamp=false` 时两者是同一个文件）；种子出错时也不能启动，否则一份空快照盖掉那个读不了的文件。列举 worker 不能早启动：一个目录刚入队、它后面的 `listed` 行还没读到，worker 就把这一页的子目录又入了一遍；文件中途有坏行时，前面的目录已经在扫了。
  - **checkpoint 时机**：三个——种子之后立刻一份（同步；见顺序不变量 ⑤），之后每 `list_checkpoint_interval_sec` 秒一份（配置项，默认 1800；负数启动报错；间隔作为参数传给 `StartJournalCheckpoints`，没有包级变量：`run()` 取配置值，不经 `LoadConfig` 构造的 Config 里它是 0，回退到默认值，测试直接传入自己要的间隔），扫描结束后一份（`Stop()`，在 `out.Close()` 之前）。没有 LIST 失败时，扫描正常结束、队列和进度表都空了，最后的 `list_checkpoint.txt` 是**空文件**，不留 `list_checkpoint.txt.tmp`。每份快照在 run.log 记一行 `journal: snapshot <路径>: queued=N in_flight=M bytes=B took=T`。游标行按 `\x1f` 切分两个转义后的字段，NextMarker 是真实 key 可能含 `|`/`\n`——转义让它们也能逐字节往返。
  - **出错**：快照在改名之前出任何错（打开或写临时文件、fsync、结果文件 flush 或 fsync 失败——磁盘满等）→ 删掉临时文件、run.log 记一条错误、**上一份快照原样保留、扫描继续**（`snapshotNow`）；被杀后从上一份恢复。日志的尾注分两种：有上一份时是 `the previous snapshot is kept`；这一轮的第一份就失败时没有上一份，是 `no snapshot exists yet`。每失败一次，汇总里的 `journal_snapshot_failed` 加一（第一份和最后一份失败也算）。扫描不受影响、照常做完、退出码不变，别的数字都正常，所以这一行是 `run.log` 之外唯一的迹象：它不是 0 时，这一轮的 `list_checkpoint.txt` 可能是旧的，也可能根本不存在（第一份就失败时），要去 `run.log` 里看 `journal: snapshot` 的错误行。错误以 `flush results: flush` 开头的要格外注意：那是结果文件刷盘失败，那个文件后面的行都写不进去了（§9 的 bufio 条目）。`list_checkpoint.txt.tmp` 被杀时会留下半个，下一次快照打开时截断重写，不用清理。
  - **内存**：进度表只放「已取出、没做完」的目录（数量 ≈ 列举并发度 + LIST 失败的目录），游标越过的页簿记随手丢；`listedPages` 只放被杀时已列未完的页（通常几十条）。两者都不随桶的规模、也不随这一轮做过多少目录增长。队列本身的内存不在其内（spec §7 实测外推：1 亿目录约 3.2 GB，和 journal 无关；把队列放到盘上是预留的优化，这次没做，见 §9.1）。
  - **恢复**（`seedFromJournal`，逐行读、不建全量表）：`discovered` 行 → `Seed`（从头列）；`cursor` 行 → `SeedWithMarker`；`listed` 行 → `Lister.AddListedPage`（「前缀、起始 marker、结束 marker」三元组进小表）。**任何读错误**——打不开、读出错（例如单行超过 1 MiB）、最后一行没有换行（残行：快照只经改名产生，被杀不可能留半行，遇到就是文件被截断过，而缺的尾巴正是排在最后的在途目录）、坏行（含旧 `done` 行）、一个目录行都没有（空文件、或只有 `listed` 行）——都**什么都不扫**：没有列举 worker、没有快照循环，run.log 记一条 `journal: not started because seeding failed`，汇总照常打印，退出码 1，这一轮**不写快照**，原来的文件保持不动（`output_dir_timestamp=false` 时它正是本该被覆盖的那个文件，不能拿空快照盖掉报错所指的文件）。**重列时子目录什么时候跳过**：重列到小表里有的页——同一个前缀、从同一个起始 marker 请求、并且这一页返回的下一页 marker 也和记的一样——页上的子目录不再入队（它们是同一份快照里的行，种子阶段已经入队）；**两头都比**的原因：被杀那一轮只列到它当时的结束位置，续跑时同一页的边界若往后挪了（`max_keys` 调大、两轮之间桶里有删除、分页 bug 时有时无），页的尾巴上是它从没列过的内容，那里的子目录既不在队列也不在进度表，只按起始 marker 认页会把它们一起跳过、整棵漏掉。对不上的页子目录照常入队，最多重复，不会漏；页上的对象照常重新检查（结果文件里出现两次）。**续跑轮自己的第一份快照**是在它的进度表还空着时写的，所以没有 `listed` 行：在它和「重列那些页」之间再被杀，下一次续跑会把那些子目录再入队一次——重复，不是漏。**同一个目录在一轮里可能被列两次**（服务端分页 bug 让同一个子目录在下一页再出现；或续跑时页的边界对不上，子目录被再次入队，而其中有的目录自己已经有了一行）。工具不去重（那要记住所有入过队的目录）；为了保证这样也不漏，进度表给每一页记下**它自己的起始 marker**（`RegisterPage` 的参数，不是上一页的结束 marker），两次列举的页各记各的，快照里的游标和 `listed` 行不会把两次列举混在一起（`TestTrackerKeepsTwoListingsOfOnePrefixApart`）。**对服务端的要求**：跳过要成立，同一个页边界必须返回逐字节相同的 marker——marker 是真实 key，天然成立。续跑不检查 `max_keys` 是否和上一轮相同，只写进文档：要重复最少，就用和被杀那一轮相同的值。**与 `-prefix` 互斥**（journal 即 scope）。
  - **验收标准**：任何出错/竞态的后果只能是"恢复时多做工作"，不允许"有对象漏检"。单测钉死——行格式与往返：`TestParseJournalLineDiscoveredPrefix`、`TestParseJournalLineCursorSplitsOnSeparator`、`TestParseJournalLineEmptyPrefix`、`TestParseJournalLineListed`、`TestParseJournalLineRejectsDone`、`TestFormatJournalEvent`、`TestSnapshotEmitsCursorWithPipeOrNewlineMarker`（含 `|`/`\n` 的 marker 往返）；进度表只留在途目录：`TestTrackerHoldsOnlyTakenUnfinishedPrefixes`、`TestTrackerKeepsPrefixWhoseListingFailed`、`TestTrackerListedPagesFollowTheCursor`、`TestTrackerPageStartsWithTheStartMarker`、`TestTrackerFrozenOnPartialPage`、`TestTrackerKeepsTwoListingsOfOnePrefixApart`；取出即登记、子目录先于登记：`TestListerRegistersPrefixWhenPopped`、`TestListerEnqueuesSubPrefixesBeforeRegisteringPage`、`TestQueuePopCallbackSeesItemAlreadyRemoved`、`TestQueueSnapshotHoldsTheLock`、`TestQueueLenDoesNotTakeTheLock`、`TestSnapshotAlwaysHoldsEveryUnfinishedDirectory`（一边持续取出，一边反复快照，每个目录始终能在文件里找到）；快照顺序与出错：`TestWriteJournalSnapshotWritesQueueRows`、`TestWriteJournalSnapshotWritesInFlightRows`、`TestWriteJournalSnapshotReplacesPreviousFile`、`TestWriteJournalSnapshotFlushesResultsBeforeReplacing`、`TestWriteJournalSnapshotCopiesTheTrackerBeforeFlushing`、`TestWriteJournalSnapshotSyncsTempFileBeforeRename`、`TestWriteJournalSnapshotFailureKeepsOldFile`、`TestStartJournalCheckpointsWritesFirstSnapshotSynchronously`、`TestRunJournalCheckpointsTicksAndWritesFinalSnapshot`、`TestCheckpointOrderAndDurability`、`TestSnapshotNowFailureLogNamesWhatIsKept`、`TestJournalCheckpointsCountFailedSnapshots`；汇总里的 `journal_snapshot_failed`：`TestStatsJournalSnapshotFailed`、`TestStatsPrintSummaryJournalSnapshotFailed`；`FlushAndSync`：`TestOutputFlushAndSyncWritesAndSyncsResultFiles`、`TestOutputFlushAndSyncReturnsSyncError`；续跑：`TestSeedFromJournalSeedsRowsInFileOrder`、`TestSeedFromJournalRejectsUnusableFiles`、`TestJournalResumeRoundTrip`、`TestJournalResumeDoesNotEnqueueAListedSubprefixTwice`、`TestJournalResumeSecondKillStillSkips`、`TestListerResumeSkipsSubPrefixesOfAListedPage`、`TestListerEnqueuesSubPrefixesOfAnUnlistedPage`、`TestListerListedPageNeedsTheExactMarker`、`TestListerListedPageNeedsTheSameEnd`；整条流水线：`TestRunMode2CompletedScanLeavesAnEmptyJournal`、`TestRunResumeJournalBadFileScansNothingAndKeepsTheFile`、`TestRunResumeJournalListsOnlyWhatTheSnapshotSays`、`TestRunSummaryCountsFailedSnapshots`；真实进程（子进程、真的 `SIGKILL`）：`TestJournalScanSurvivesKillAndResumesToEnd`，见 §7.4 末尾。本地 minio 冒烟见 §7.4。

21. **中转 PUT 的 UNSIGNED-PAYLOAD**（`PutObjectStream`/`UploadPart`，`withUnsignedPayload`）：aws SDK v2 **无法**在纯 HTTP 上签名不可 seek 的流——payload-hash middleware 需要读完回卷，aws-chunked trailer 逃逸仅在 TLS 下启用，裸跑必报 "request stream is not seekable"。因此中转 PUT 一律换 `x-amz-content-sha256: UNSIGNED-PAYLOAD`（裸 body 直发、无分帧、无缓冲）。这同时是**特性**：中转的字节保真由 ETag 终验端到端把关，不依赖传输层签名；且 wire 上永远不出现 aws-chunked 帧形态（对落盘了分帧的那台故障服务器而言，任何新上传都不可能再产生同类损坏）。**不要**移除该选项"恢复签名"——会回到不可 seek 报错。seekable 源（`PutObjectLocal` 的文件、测试里的 `bytes.Reader`）走默认 full-payload-hash 裸发。工具发出的上传请求也永远不带 `Content-Encoding: aws-chunked` 这个头——它说明当初那个请求是怎么发的，不是内容的编码方式（源对象的 `Content-Encoding` 里带这一项时，备份上传也不带它，见不变量 33）。伪服务器解码 PUT body 必须按 `Content-Encoding: aws-chunked` 条件分支（`decodePutBody`），无条件解码会把裸 body 解成空串。
    **签名时请求头的值里连续的空格**（2026-12-25 起；`sigv4_spaces.go`）：标准 SigV4 和存储的默认都是「去两端空白、连续空格折成一个」，aws-sdk-go-v2 照这个签名（`aws/signer/v4/v4.go:465`）。存储的验签开关关掉时，它只去两端的空格、中间不折叠，带连续空格的值（自定义元数据 `a  b`、`Cache-Control` 里逗号后两个空格）上传会被拒（403 `SignatureDoesNotMatch`，这一行记 `stage=upload`）。配置项 `sigv4_collapse_spaces` 默认 `true`（折叠，和存储的默认一致）；写 `false` 时工具给客户端加一个 Finalize 中间件（`keepSpacesSigner`，插在 SDK 的签名中间件 `Signing` 之后）：签名头的值里没有 SDK 的清理会改动的内容时请求一个字节都不动，有的话按 SDK 的规则重算规范请求、只把值的清理换成「每个值去两端空白、值之间用逗号连接」，替换 `Authorization` 里的 `Signature=`；host 只去两端的空格（2026-12-26 起逐值清理、host 按 SDK 的写法；此前多值头是整串去两端空白，host 和别的头一样去所有空白）。请求头上实际发的值不变，存储保存的元数据不变。标签和访问权限不受影响：标签的空格编码成 `%20`，访问权限在请求体里。「不折叠」这一档的规则按用户的描述实现（去两端空白、中间不折叠），只在按这个描述写的验签桩上验证过，私有存储上没有实测；依赖它之前先在存储上用一个带两个空格的元数据值试一次。回归钉：`TestSigV4SpacesLeavesTheSDKSignatureAlone`、`TestSigV4SpacesResignsAValueWithConsecutiveSpaces`、`TestSigV4SpacesResignsEveryValueOfARepeatedHeader`、`TestSigV4SpacesCleansEachValueTheWayTheSDKDoes`、`TestSigV4SpacesSkipsUnsignedOrForeignAuthorization`（`sigv4_spaces_test.go`）、`TestLoadConfig_SigV4CollapseSpaces`、`TestPrintConfigNamesTheSigV4CollapseSpacesSwitch`（`config_test.go`）。
    **与 SDK 的逐项对比（2026-12-26）**：读了三处来源——AWS 文档（IAM 用户指南的 Create a signed request：值要「trim any leading or trailing spaces」「convert sequential spaces to a single space」「separate the values for a multi-value header using commas」，查询串在编码之后按键名排序）、aws-sdk-go-v2 v1.48.0（`aws/signer/v4/v4.go` 的 `Build`、`buildCanonicalHeaders`、`buildCanonicalString`、`buildStringToSign`；`aws/signer/internal/v4/` 的 `StripExcessSpaces`、`GetURIPath`、`EncodeQuery`、`SanitizeHostForHeader`、`deriveKey`；`middleware.go` 的 `ContentSHA256Header`；`service/s3 v1.114.10` 的 `auth.go` 里 ID 为 `Signing` 的 `signRequestMiddleware` 和 `endpoints.go` 的 `SetDisableDoubleEncoding`）、minio-go v7.0.91（`pkg/signer/request-signature-v4.go` 的 `getCanonicalHeaders` 逐值 `signV4TrimAll`，`utils.go` 里它是 `strings.Join(strings.Fields(v), " ")`——连值内部的 tab 也折成一个空格，比 SDK 更激进；查询串用 `url.Values.Encode()`，只按键排序）——再用仓库里的 `sigv4_spaces.go` 原样对着真实 SDK 签出的请求实测（进程内捕获，请求不发给任何存储）：14 种 S3 请求（PutObject 两种、ListObjects、GetObject、HeadObject、标签、ACL、四个分段上传操作、HeadBucket、CreateBucket）和 9 个手工请求，用工具的拼装方式配 SDK 的清理规则重算，签名与 SDK 发出的全部相同；装上工具的中间件后，线上的签名与工具不折叠规则重算的全部相同。**结论：重算签名与 SDK 的差别只在头值的清理这一处**（工具不折叠值内部的空格，是有意的）。逐项相同的是：路径（`EscapedPath()`，S3 关掉二次编码；SDK 的 `GetURIPath` 在 URL 带 `Opaque` 时优先用它，工具不处理，smithy-go 不设 `Opaque`）、查询串（每个名字和值单独编码、空格写 `%20`，按编码后的名字再按值排序；SDK 签名前已把 `RawQuery` 改成规范形式）、签名头的集合与顺序（取自 `Authorization`）、host（SDK 签名前调 `SanitizeHostForHeader` 去掉默认端口并写回 `r.Host`，工具随后读到的是同一个值）、content-length（只在大于 0 时签，取 `r.ContentLength`）、payload hash（读 `X-Amz-Content-Sha256`；S3 每个操作都由 `ContentSHA256Header` 把它设成签名用的那个值）、scope、派生密钥、待签串、`Authorization` 的写法；`Retry` 插在 `Signing` 之前，所以每次尝试都重新签名，工具的中间件跟着重跑。仍然不同的边角：工具用 `r.Header.Values(name)` 读头值（按规范大小写查），SDK 遍历 map 按小写合并——只有头被直接塞进 map 且大小写不规范时才有差别（工具和 SDK 都不这么写）；SigV4a 的 `Authorization` 工具读不了，原样放行（S3 默认先选 sigv4）。工具自己发不出多值头（往请求上放头的只有四处 `Header.Set`，元数据是 map），所以逐值清理是补潜在的坑；存储对多值头、以及关着开关时怎么清理值，都没有实测。

22. **wire 层双重边界编码**（`s3client.go` `wireDecoder` + `output.go` `rowSep`/`escapeServerField`）：server 字段（key/prefix/marker）跨两个边界，每个边界各做一次解码或编码，且**仅做一次**：
  - **边界 A（wire 出口）**：`encoding_type_url=true` 时 LIST 请求带 `EncodingType=url`，wire 上 server 字段 URL 编码（保护 XML 反序列化免受 `\x1f` 等 XML 1.0 非法控制字符撕裂）。SDK 不解码，出口由 `wireDecoder.decode(raw)` 统一 `QueryUnescape`——`ListPage` 对 `Contents.Key`、`CommonPrefixes.Prefix`、`NextMarker`/Contents-key-fallback 都调 `decode`。wire decode 失败（stray `%XX`——server bug）保留原值 best-effort，`listLogger.Warn` 一次/页（非 debug_log 门控——生产信号不能被吞）。
  - **边界 B（文件写入）**：server 字段（key/prefix/marker/ETag）写进任何记录文件时都过 `output.go` 的 `escapeServerField`（2026-11-30 起）。**它就是 S3 `encoding-type=url` 的编码规则**：字母、数字和 `- _ . / *` 原样，空格写成 `+`，其余每个字节写成大写的 `%XX`（非 ASCII 按 UTF-8 逐字节）。例子：`dir one/two three.txt` 写成 `dir+one/two+three.txt`。规则的来源有两个，互相印证：2026-11-30 在 AWS（ap-northeast-2）和本地 minio 上实测，17 个名字（含空格、`/`、`+`、`%`、`~`、`*`、`&`）两边给出的编码逐个相同；minio 的源码（`cmd/api-utils.go` 的 `s3URLEncode`，RELEASE.2025-09-06T17-38-46Z）对全部 256 个字节规定了同一条规则。**为什么要跟服务端一致**：结果文件里对象的名字，就是 wire 上（LIST 带 `encoding-type=url` 时）服务端给出的名字：`aws s3api list-objects --encoding-type url` 打印出来的、本工具自己开着 `encoding_type_url` 的 LIST 收到后还没解码的，都是它，逐字节相同，拿编码后的名字直接对比的工具（比如和 `aws s3api` 的输出按字符串对账）能对上；解码后再用的工具本来就两种写法都读得回，不受影响。**和旧写法的差别只有 3 个字节**：2026-11-30 之前用的是 Go 的 `url.QueryEscape`，它把 `/` 写成 `%2F`、`*` 写成 `%2A`、`~` 原样保留。读入侧（`resume_list.go`/`backup_source.go`/`multipart_line.go`/`journal.go`，在 `\x1f` 分割后对每段 `url.QueryUnescape`）没有改，两种写法它都解得开，所以旧的结果文件和 journal 照常读得回。调用点：`output.go` 的 `WriteListFailed`/`WriteCheckFailed`/`WriteMpCheckFailed`/`WriteListParseFailed`/`renderMultipartOffsets`/`renderLineFmt`，`journal.go` 的 `formatJournalEvent`。bucket 字段来自 CLI、不转义；offsets 是纯数字不转义；owner 非空时为 `[a-z0-9]+`（server 约定），不写进行里，只作目录名，走 `ownerDirName` 过滤（空/`.`/`..` 精确匹配或含 `/`/`\` → `_unknown`）——那是防越狱防御，不是编码。回归钉：`TestEscapeServerFieldIsTheS3Encoding`（全部 256 个字节，加两个服务端列出来的原始应答）、`TestEscapeServerFieldDiffersFromQueryEscapeInThreeBytes`、`TestEscapeServerFieldReadsBack`、`TestEscapeServerFieldPlainNameAllocatesNothing`（名字里没有要转义的字符时原样返回、不分配）、`TestReadersAcceptBothEscapings`；失败行的 owner 字段 `TestOutputFailureRowsNameTheOwner`、`TestCheckerCheckFileRowNamesTheOwner`、`TestParseCheckFileLine`；真实端点上的整条链路是 `TestRowsFeedBackRealS3`（§7.3）。
  - **ETag 也是 server 字段**（2026-11-30）：每个对象行的第三个字段是对象的 ETag，写入时同样过 `escapeServerField`、读取时同样 `QueryUnescape`。正常的 ETag（32 位 hex、`-`、数字）转义前后一样；服务端返回含 `|`、`\x1f` 的 ETag 时（`list_parse_failed.txt` 会原样记下它），转义保证行结构不散。
  - **行分隔符 `rowSep = "\x1f"`**（ASCII Unit Separator）：S3 key 可合法包含 `|`，旧 pipe 分隔会把含 `|` 的 key 静默错切。`\x1f` 是 ASCII 控制字符，不可能出现在 S3 key 里。
  - **`invalid_keys.txt` 已整体移除**：`\x1f`+转义让任何 key 都能往返，旧"拦截含 `|` 的 key 到 invalid_keys"成死代码。`InvalidKeys` stats 字段、`invalidKeysCh`、`WriteInvalidKey`、`strings.Contains(o.Key, "|")` 短路检查全部删除。
  - **单版本策略**：旧格式（`|` 分隔、未转义）的文件不可读，行尾没有 ETag 的对象行（2026-11-30 之前写的）也不可读——记录文件只用最新版本，不做旧格式兼容。例外：`-list-file` 手写纯 prefix 行仍是活功能（空 marker 时单字段 prefix 是合法条目）。转义写法新旧两种都读得回：2026-11-30 之前的 `url.QueryEscape` 写法和现在的 `escapeServerField` 写法，`QueryUnescape` 都解得开；读入侧没有为旧写法加任何代码。
  - **probe-verified minio 语义**（RELEASE.2025-09-06T17-38-46Z）：`NextMarker` 出口编码、`url.QueryUnescape` 对字面 `+` 的处理（wire 上 `+` 恒为空格，字面 `+` key 在 wire 上已转义为 `%2B`，无歧义）。

23. **short-response quirk 检测**（`lister.go` `checkShortResponse`）：S3 LIST 返回 `IsTruncated=true` 但 `entries < max_keys` 是矛盾信号——服务端分页错误。`checkShortResponse(out, prefix, marker, entries, truncated, maxKeys)` 在列举器的每个 LIST 页调用：`maxKeys <= 0`（无 LoadConfig 的直接 Config）禁用检测；`!truncated` 直接返回（非末页无需检查）；`entries >= maxKeys` 直接返回（正常情况）；否则 `out.WriteShortResponseWarning(prefix, marker, returned, maxKeys)` 写到 `listLogger`（非 debug_log 门控）——生产信号不能被吞。`max_keys` 不配时默认 1000（`LoadConfig` 填入）；为 0 的只有不经 `LoadConfig` 直接构造的 Config。

24. **无 common-prefix 启发式**（坑 11）：Contents 与 CommonPrefixes 由 wire XML 标签权威区分，**绝不**引入客户端 `HasSuffix(key, "/")` 启发式——`delete_marker_list_tool` 曾因此静默丢对象。任何 key（包括以 `/` 结尾的真实对象）都按 wire XML 标签路由到 objCh 作普通对象；common prefix 只来自 `CommonPrefixes.Prefix`。回归钉：`TestListerSlashSuffixKeyFlowsAsObject`（check 模式）、`TestListerSlashSuffixKeyFlowsAsObject_ListOnly`（list-only 模式）。

25. **周期内的耗时统计**（`latency.go` `LatencyTracker`，LIST 和 GET 各一个）：长跑的全程平均延迟会被早期 spike 稀释、掩盖当前批次健康，所以耗时不记全程的，只记周期内的（哪些字段、哪些模式，见不变量 14）。`LatencyTracker` 按固定长度的周期（`latency_window_sec`，默认 60s，负值启动报错）维护 `count`/`sumNs`/`maxNs`，周期到期后重置；`Record(d)` 与 `Snapshot()` 在周期过期时先 rotate。零值可用（1 分钟默认周期首用锁定，`SetWindow(<=0)` 保留默认）。`Stats.AddListCall` 计一次 `ListCalls` 并往 `listLatency` 记一个样本，`Stats.AddGetCall` 计一次 `GetCalls` 并往 `getLatency` 记一个样本（快照字段 `ListLatencyAvgMs`/`ListLatencyMaxMs`、`GetLatencyAvgMs`/`GetLatencyMaxMs`，进度行用）；`SetLatencyWindow` 同时设置两者的周期长度。周期内的耗时让操作员能在长跑中看到当前批次的延迟，而非被早期 spike 主导。回归钉：`TestLatencyTrackerWindowedStats`、`TestLatencyTrackerRotatesOnWindowExpiry`、`TestLatencyTrackerZeroValueUsable`、`TestLatencyTrackerSetWindowMidRun`、`TestLatencyTrackerMonotonicMax`、`TestLatencyTrackerSnapshotIsIdempotent`、`TestLatencyTrackerConcurrentRecord`、`TestStatsLatencyWindowAppliesToListAndGet`（周期长度同时作用于 LIST 和 GET）、`TestStatsIncrAndSnapshot`、`TestProgressLineBucketMode`（`list_avg_ms`/`list_max_ms`、`get_avg_ms`/`get_max_ms`）、`TestProgressLineCheckFileMode`（`-check-file` 的进度行带周期内的 GET 耗时）、`TestStatsPrintSummaryCheckMode`、`TestStatsPrintSummaryListOnlyMode`、`TestStatsPrintSummaryCheckFileMode`、`TestStatsPrintSummaryBackupMode`（四种模式的汇总都不带耗时）。

26. **debug_log 每次 LIST 请求诊断**（`s3client.go` `listPageOnce`）：`cfg.debug_log=true` 时每个 LIST 调用打三行 Debug 级 slog（路由 stdout → run.log）——`list-page req`（marker/delim/maxKeys，调用前）、`list-page err`（req_id + 完整 err，失败时）、`list-page resp`（next/truncated/nContents/nCP，成功时）。req 行记 `marker`（本页请求的 marker），resp 行的 `next` 是出口解码后的原始 key 形态。所有 3 处 `Debug` 调用 nil 守卫（`if c.debugLogger != nil`），无 logger 时不打。`main` 在 `cfg.DebugLog=true` 时构造 `slog.New(slog.NewTextHandler(stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))` 注入到所有 worker。回归钉：`TestListPage_DebugLogEmitsReqRespLines`、`TestListPage_DebugLogEmitsErrLine`。`extractRequestID(err)`（`errors.As` 到 `*awshttp.ResponseError`）nil 安全，已在 backup/checker 多处使用。

27. **每个桶开始前的探测**（`main.go` `preflightCheck`/`preflightProbeEndpoint`；2026-12-22 起分严格和宽容两种，用户定「启动时严格、运行中途宽容」）：`scanBucket`、`checkFileBucket` 和 `backupBucket` 开头（`run`、`runCheckFile`、`runBackup` 转调它们）、任何 worker 启动之前，对每个 endpoint 发一次 HEAD bucket（没有自己的时限，见下一条）。**所有模式都跑**——扫描（`-prefix`）、`-list-file`、`-check-file`、`-backup-file`、`-resume-list`、`-resume-check`、`-resume-backup`；多桶的运行里对每个要发请求的桶各跑一次（清单是空的桶不发请求，也不跑）。
  - **时限和超时的报错**（2026-12-29 起）：探测的请求没有自己的时限，和别的读请求一样——域名解析和建连受 `dial_timeout` 约束，等应答受 `response_header_timeout` 约束（`https` 时握手另有限定的 10 秒），SDK 对同一次请求最多发 3 次。所以节点完全不应答时默认 30 秒（3 × `dial_timeout`）报错，接受了连接却不应答时 90 秒（3 × `response_header_timeout`）；`response_header_timeout: 0` 时等应答没有上限，和扫描里的请求相同。超时的报错写明是哪一步（`probeTimeoutStep`），写在 SDK 的原始错误前面：`its name lookup timed out (dial_timeout 10s covers the name lookup and the TCP connection)`、`connecting to it timed out (dial_timeout 10s)`、`the TLS handshake timed out (its limit is fixed at 10s)`、`it accepted the request and did not answer within response_header_timeout (30s)`；不是超时的错误照旧只带 SDK 的那一个。此前整个请求限时 10 秒、写死在代码里：一次域名解析要 10 秒的环境里（AAAA 查询第一台 DNS 回拒绝、第二台不应答，Go 的解析器要把两台各试一轮；glibc 拿到 A 应答就返回，所以 curl 不受影响），写域名的 endpoint 过不了探测，SDK 又在请求超时后把原因换成 `canceled, context deadline exceeded`。
  - **严格**：单桶的各个模式，以及一次多桶执行里第一个真正开始处理的桶。任何一个节点失败（连接拒绝/超时/5xx = 节点出错；403 = AK/SK 错；404 = 桶不存在）就返回第一个错误，不启动任何 worker。存储给了应答但拒绝时，扫描运行里这个桶记 `not_scanned`、备份运行里记 `not_backed_up`，运行继续；没有应答时整次运行停下，`run.log` 记 `bucket=X stopped err=preflight: endpoint <地址> failed: <原因>`。记为 `skipped` 的桶不发请求，不算「第一个」：补完时第一个接着做的桶仍然是严格检查。
  - **宽容**（`cfg.preflightTolerant`，由 `runScanBatch`、`runBackupBatch` 在第一个处理过的桶之后设置，`forBucket` 复制配置时一并带过去）：只要有一个节点应答 200 就通过。不应答或应答 5xx 的节点各记一行 `preflight: endpoint <地址> failed: <原因>; bucket X goes on: A of B endpoints answer`，写到终端和桶自己的 `run.log`。绑定在这些节点上的 worker 会请求失败、进入慢速模式，和节点在一个桶做到一半时挂掉一样（不变量 10）；失败的行照常进 `backup_failed.txt`、`check_failed.txt`、`list_failed.txt`，之后用 `-resume-dir` 重试。一个节点都不应答 200 时和严格检查一样返回错误；有节点给了 4xx 应答的优先报它，因为那说明密钥或桶有问题，比「没有应答」更能说明原因。
  - **归档清单的上传**（`uploadBackupList`）只发一个请求、只走一个节点，原来固定是 `endpoints[check_concurrency % 节点数]`。那个节点挂掉时，即使检查是宽容的，运行也会在这里停下。现在 `archiveNode` 在检查发现这个节点不应答时，改走检查确认应答的第一个节点；检查全部通过时和原来相同。`preflightCheck` 把每个节点是否应答记在 `cfg.healthyEndpoints` 里。
  - `preflightProbeEndpoint` 返回 error（不直接 `os.Exit`）。回归钉：`TestPreflightProbeSuccess`、`TestPreflightProbeWrongCredentials`、`TestPreflightProbeBucketNotFound`、`TestPreflightProbeServerError`、`TestPreflightProbeConnectionRefused`；没有自己的时限和超时的报错 `TestPreflightProbeIsNotCutOffAfterTenSeconds`（节点 11 秒后应答、`response_header_timeout` 20 秒时通过；它要等 11 秒，`go test -short` 跳过）、`TestPreflightProbeSaysTheAnswerDidNotCome`、`TestPreflightProbeSaysTheNameLookupTimedOut`、`TestProbeTimeoutStepNamesTheStep`，探测的函数也在 `TestReadsCarryNoTimeoutOfTheirOwn` 的检查范围里；严格与宽容 `TestPreflightCheckStrictStopsOnOneEndpointThatDoesNotAnswer`、`TestPreflightCheckTolerantGoesOnWhenAnEndpointAnswers`、`TestPreflightCheckTolerantFailsWhenNoEndpointAnswers`；整次运行 `TestScanBatchStopsWhenAnEndpointIsDownAtTheStart`、`TestScanBatchGoesOnWhenAnEndpointStopsAnsweringLater`、`TestBackupBatchStopsWhenAnEndpointIsDownAtTheStart`、`TestBackupBatchGoesOnWhenAnEndpointStopsAnsweringLater`、`TestResumeBackupIsStrictForTheFirstBucketItWorksOn`、`TestResumeBackupGoesOnWhenAnEndpointStopsAnsweringLater`（假 S3 用第二个监听地址当另一个节点，把它关掉就是节点挂掉）。测试里的 fake server（`fakeBackupS3Server`、`fakeListS3`、`killS3`）都在 handler 里加了 `HEAD /<bucket>` 的 200 响应让探测通过。

28. **进度行：定时打一行，带速率和活跃 worker 数**（`progress.go`）。2026-12-02 起进度行不再由 worker 数对象触发。旧设计是每个 worker 每处理 `progress_interval` 个对象打一行，输出量随并发数和速度线性增长（24 个 worker、10 万对象/秒时约 40 行/秒，10 亿对象的一轮约 40 万行）；现在是一个**独立的 ticker goroutine**（`StartProgress` → `runProgressTicks`）每 `progress_interval_sec`（默认 10 秒）打**一行**，打多勤只由这个间隔决定。
  - **一行里有什么**：行首是打印这一行的时间（`2026/12/02 14:29:12`，本地时间，精确到秒，写法同 run.log 里其他日志行，即 `log` 包默认的日期时间格式；紧跟其后的 `inflight` 行属于同一时刻，不另带时间）。然后是各模式原有的统计字段照旧（不变量 15），去掉旧的 worker ID 前缀和 `(listed=N)`/`(checked=N)`/`(backed=N)`。行尾的 `q=` 留着，但只报**工作排队**的两处：`q=pfx:N obj:N`——`pfx` 是 BFS 队列里等列举的目录数（`Queue.Len`），`obj` 是 lister→checker channel 里等检查的对象数（`len(objCh)`；backup 模式是等中转的任务数）；文件输入模式没有目录队列，只有 `q=obj:N`。各个结果文件 writer channel 的长度不再报。新增两样。`(rate=N/s)`：上一行到这一行之间进度计数器每秒涨了多少（桶模式数 `list_all`，文件输入模式数 `read`；第一行算的是 ticker 启动以来的）。每个 worker 池的 `<name>_active=忙/总`，顺序固定 check 在前、list 在后：`check_active=14/16 list_active=8/8`；`-check-file` 只有 `check_active`，list-only 只有 `list_active`，`-backup-file` 是 `backup_active=N/M`（N 是 `check_concurrency`）。这一轮没有的池不打。池之后是 `nodes_ok=<正常数>/<总数>`：没有被隔离的节点数 / 配置里的节点总数（节点上有 worker 处在慢速模式就算被隔离，见不变量 10；例如 `nodes_ok=2/3`）。四种运行模式都打，只给个数、不写节点地址——哪个节点被隔离了、什么时候恢复，看 run.log 里的两行日志（见不变量 10）。
  - **「忙」的意思**：worker 手上有活。check / backup worker 在 `c.Handle(obj)` 前后 `begin`/`end`；list worker 在 `Lister.Run` 里取出一个目录时 `begin`、这个目录做完 `end`。不在这两处之间的 worker 在等活（卡在 `range objCh` 或 `Queue.Pop` 上）。所以 `check_active=2/16` 是 14 个 checker 在等任务——列举是瓶颈；`=16/16` 是全在干活。表是 `workerPool`（每类 worker 一张），每个 worker 一行两个 `atomic.Int64`：`busy` 是 1（手上有活）或 0（在等），`req` 是在途请求的发出时刻（0 = 没有）。时刻取自单调时钟（`clockOrigin`/`monoNow`/`monoSince`，即 `time.Since` 进程启动时刻）：NTP 校时不会把「开了多久」拉长、缩短或变成负数。只有 worker 自己写、只有 ticker 读；热路径上每个对象 2 次、每个请求 2 次 atomic store，每个请求再 2 次时钟读取，没有锁、没有分配（2026-12-02 用 `testing.AllocsPerRun` 实测为 0）。
  - **`inflight` 行**：某个 worker 的 `req` 距今达到 `inflight_threshold_sec`（默认 10 秒；`run()` 用 `printer.SetInflightAfter(inflightThreshold(cfg))` 设进去）时，进度行后面紧跟一行 `  inflight: check-3 (28s) list-7 (12s)`——这个 worker 的**一个请求**已经发出这么久还没返回。两行在同一次 `Write` 里写出，别的东西（比如 `debug_log` 的行）落不进它们中间。`ProgressPrinter` 自身不带锁：只有 ticker 这一个 goroutine 调 `Print`，所以它也不能并发调用。请求在途由 `S3Client` 报告：`newWorker` 用 `SetActivity` 给客户端挂上这个 worker 的那一行，之后 `c.api` 是 `tracedAPI`，每个请求发出时写 `slot.req`、返回时（成功或失败都一样）清零。`GetObject` 算到响应头回来为止，读 body 不算（range GET 最多读到 `whole_object_probe_threshold`，无妨）。
  - **什么时候会出现**：正常的请求只要几毫秒——一页 LIST、一次 128 字节的 range GET、中转时按原始分段上传的一个 part——所以一个请求开到 10 秒，基本就是节点不应答。节点不应答时，一次请求要到约 3 倍 `response_header_timeout` 才报错（默认 30 秒 → 约 90 秒），这段时间里这一行点名它；`response_header_timeout` 配成 0 的话卡住的请求永远不停，这一行是它在进度输出里唯一的迹象。**计时按请求各算各的**：多段对象的中转是每段一个 PUT 请求（段的大小是行里 offsets 给的原始分段），这一段传完就清零、下一段重新计时，所以由很多短段组成的大对象不会被点名；单独某一段的 PUT 传到 10 秒以上才会。**一个会点名但属正常的情况**：backup 模式里的普通对象是**一个** PUT 请求传完整个对象，传多久这行就点名多久。
  - **起止**：`scanBucket`/`backupBucket`（`run()`/`runBackup` 转调它们）在 worker 启动前 `StartProgress`，在打印 summary 之前 `progress.Stop()`（三个出口各一处：文件输入、桶扫描、backup）。`Stop` 等 ticker goroutine 退出才返回，所以 summary 里、summary 之后不会有进度行，`run()` 返回之后也没有人再往 stdout 写。可以重复调用。第一拍在间隔之后：几毫秒就结束的运行（种子文件读不出来、preflight 失败）一行都不打；种子读得比一个间隔久（上亿行的 journal）时中途会打出一行，统计字段都还是 0、只有 `q=pfx:` 随着读进来的目录在涨，正常。
  - **配置**：`progress_interval`（对象数，默认 5000）换成 `progress_interval_sec`（秒，默认 10）；旧配置里的 `progress_interval` 被当成未知键忽略，取默认 10 秒（有意如此，不做兼容）。点名阈值是 `inflight_threshold_sec`（秒，默认 10）。两个键的规则相同：类型是浮点，只为了让测试能用毫秒级；不配或 0 取默认；负值、NaN、无穷大启动报错（`LoadConfig`）。运行时都经 `secondsFromConfig(值, 默认秒数)` 换成 `time.Duration`：四舍五入到纳秒后不足 1 纳秒的值也取默认，否则会变成一个不停打行的 ticker。`StartProgress` 收到的间隔必须是正的，默认值不再由它兜。
  - **回归钉**：行格式 `TestProgressLineStartsWithTheTime`（行首是打印这一行的时间，格式同 `log` 包）、`TestProgressLineBucketMode`、`TestProgressLineCheckFileMode`、`TestProgressLineBackupMode`、`TestProgressLineSkipsPoolsTheRunDoesNotHave`、`TestProgressNamesWorkersWithARequestOpenTooLong`、`TestProgressPrinterNamesTheQueuesWorkWaitsIn`（行尾 `q=` 的四种模式，并断言结果文件的 channel 不出现）；活动表 `TestWorkerPoolReportsBusyWorkersAndRequestsOpenTooLong`；速率 `TestPerSecond`、`TestProgressCounterPerMode`（四种模式各数哪个计数器）、`TestRunProgressTicksRatesTheProgressSinceThePreviousLine`（空闲时是 0，有进展之后的那一行大于 0，再下一行回到 0）；`Stop` `TestProgressRunnerStopEndsTheTicker`、`TestProgressRunnerStopWaitsForTheLineBeingWritten`；请求上报 `TestS3ClientReportsEveryKindOfRequestOpenToTheWorkersSlot`（12 种请求各一个子测试：2026-12-24 起多了读标签、读访问权限、写访问权限）、`TestNewWorkerReportsOpenRequestsToItsSlot`（真实 HTTP）；lister `TestListerRunMarksTheWorkerBusyWhileListing`；阈值与配置 `TestProgressPrinterInflightThreshold`、`TestLoadConfig_InflightThresholdSec`、`TestLoadConfig_ProgressIntervalSec`、`TestSecondsFromConfig`、`TestPrintConfigNamesTheProgressSettings`。经过完整 `run()` 的：`TestRunScanProgressLine`（一个 checker 被扣住：`check_active=1/1`、`q=pfx:0 obj:4`）、`TestRunScanProgressLineNamesACheckerHeldOnARequest`（`inflight: check-0 (`）、`TestRunScanProgressLineCountsAListerHeldOnAList`（`list_active=1/1 q=pfx:2 obj:0`，并被点名）、`TestRunListOnlyProgressLineHasNoCheckPool`（行里没有 `check_active=`）、`TestRunCheckFileProgressLine` 和 `TestRunBackupProgressLine`（一个 worker 被扣住、另一个已经做完：活跃数恰好是 1，被扣住的那个被点名——把 `end()` 删掉就红）、`TestRunBackupProgressLineNamesTheQueuedTasks`（`q=obj:2`）。它们共用假服务器的 `holdGET`/`holdLIST`（把一个请求扣住）和 `progressGate`：`releaseOn(子串…)` 让运行一直扣到打出**同时含有这些子串**的进度输出为止，5 秒兜底（实现坏了是测试失败，不是挂住）；`assertProgressEnded` 断言 summary 开始打印的那一刻和 `run()` 返回之后都没有进度行。测试里等 channel 的地方一律带超时（`waitClosed`）。
  - **变异测试**（2026-12-02，最终代码；脚本和日志按惯例不进仓库，用完已删除；进仓库的是抓住它们的测试）：59 处故意改坏，每处跑一遍全量测试——57 处被抓住；1 处幸存，是等价变异（`>=` 改成 `>`，只差恰好等于阈值的那一纳秒）；1 处本身编译不过，它的有效写法在清单里、被抓住。这 59 处里 46 处来自一次独立审查，审查时 10 处幸存：1 处等价，9 处是真缺口（换节点后的上报、check 和 backup worker 的 `end()`、list-only 的池、rate 数哪个计数器、rate 是不是「自上一行起」、backup 的 `obj`、summary 之前没停 ticker 的两条路），都已补上测试；审查还发现文档里列着一个并不存在的测试（`TestS3ClientRequestTracingSurvivesRebind`，在一次替换测试时被脚本误删，文档没跟着改）。我自己此前写的「35 处抓住 34 处」清单不全，已作废。**没有测试、只靠读代码确认的一点**：进度输出每次是一个 `Write`，300 字节上下，带满点名也不到 1 KB，低于 Linux 管道原子写的上限 4096 字节；`debug_log` 的行可能更长，开着 `debug_log` 且 stdout 接管道时，超过 4096 字节的那一行理论上会被进度行从中间切开（进度行自身不受影响，只是可读性）。整条链路用真实二进制验证过两次（本地 minio，前面挂一个把某些 GET 扣住 12 秒的代理）：默认阈值时第 10、11 秒出现 `inflight: check-1 (10s)`、`(11s)`；`inflight_threshold_sec: 3` 时从第 3 秒多起每秒一行 `inflight: check-0 (3s) check-1 (3s) check-2 (3s) check-3 (3s)`，同一行的进度行上 `check_active=4/4 list_active=0/2 q=pfx:0 obj:596`。

29. **备份模式的 checkpoint 与续跑**（`-resume-backup`；设计 `docs/superpowers/specs/2026-12-03-backup-checkpoint-resume-design.md`）：
  - **每一轮的结果目录里有两样东西**：`backup_list.txt`（本轮的清单：`-backup-file` 时是输入文件的副本，`-resume-backup` 时是上一轮清单里没做完的行）和 `backup_checkpoint.txt`（一个行号 N：本轮清单的第 1 到第 N 行都已处理完；成功、失败、mismatch、坏行都算处理完）。续跑时把最新一轮的结果目录传给 `-resume-backup`，可以连续续跑多次。
  - **N 是「最早一个还没处理完的行」的前一行**，不是最后处理完的那一行：worker 并行，完成的顺序和清单的顺序不一致。`rowTracker` 只有在第 N+1 行报告处理完之后才让 N 前进。N 之后已经处理完的行按「连续区间」记录，不按行记录：一行长时间没完成时（很大的对象、不应答的节点），其他 worker 之后处理的行不会让它随行数增长。
  - **一行处理完 = 它的结果行已经交给输出**。worker 在 `BackupChecker.Handle` 返回之后才报告（`Handle` 的每条路径都把结果行推给输出）；坏行在写进 `parse_failed.txt` 之后由 `fileSource.onMalformed` 报告。报告得比结果早，checkpoint 就可能越过一行结果还没交出来的行。
  - **写 checkpoint 的三步顺序固定**（`rowCheckpoints.write`）：取 N → `Output.FlushAndSync()`（结果文件刷盘并 fsync）→ 写 `backup_checkpoint.txt`（先写 `.tmp` 再改名）。结果行交给输出之后，会在内存的缓冲里最多留 3 秒。如果先写 checkpoint、后刷盘，进程被杀时可能出现「checkpoint 说某一行处理完了，它的结果却没写进文件」；这一行如果是一次失败，就没有任何记录。`FlushAndSync` 出错时这一次不写 checkpoint（run.log 记一条 `backup: checkpoint not written`），上一个 checkpoint 保留，备份照常进行。
  - **时机**：每 `backup_checkpoint_interval_sec`（默认 60 秒）写一次，全部处理完之后再写最后一次（`Stop`）。每写成功一次，run.log 记一行 `backup: checkpoint <路径>: row N`，N 就是这一次写进去的行号（journal 每份快照也有一行，同理）；写不出来的那次只有 `backup: checkpoint not written` 的错误行。**`checkpoints.Stop()` 必须在 `out.Close()` 之前**：最后一次也要刷结果文件，靠的是还在运行的 writer goroutine（同不变量 20 的 ④）。
  - **换清单时的顺序固定**（`putRunList`）：新清单写进 `backup_list.txt.tmp` → fsync → 删除目录里的 `backup_checkpoint.txt` → 对目录 fsync → 改名成 `backup_list.txt`。先删 checkpoint、再让新清单出现，是为了不让旧的 checkpoint 指向新的清单：`output_dir_timestamp: false` 时，续跑就在原来的目录里把清单换成剩下的行，如果留着旧的 checkpoint（比如 50000），下一次续跑会跳过新清单的前 50000 行。中间那次目录 fsync 让「删除」比「改名」先落盘：整机断电之后，目录里不会是「新清单配旧 checkpoint」。文件系统不支持对目录 fsync 时，只在 run.log 里记一条错误，运行继续（journal 对它自己的目录 fsync 也是这样处理的）。任何一步出错都会删掉 `.tmp`。写入失败时其他都不动：旧清单和旧 checkpoint 都保留。清单 fsync 之后才改名：整机断电后它如果缺了后面一部分，续跑会漏掉对象。checkpoint 文件本身不 fsync，它丢了或旧了只会多做。
  - **续跑之前确认上一轮的进程已经退出**。`output_dir_timestamp: false` 时，上一轮如果其实还在运行，它会在续跑这一轮换掉清单之后继续写自己的 checkpoint，而那个行号描述的是旧清单；之后再续跑就会跳过新清单里没处理过的行。
  - **续跑的流程**（`backupBucket`，`resumeBackup` 非空；`runBackup` 转调它。备份运行里一个桶的备份不走这条流程，见不变量 32）：预检 → 检查上一轮的目录里有 `backup_list.txt`，没有就报错退出（这一步在打开本轮的结果文件之前：共用目录时那些正是上一轮的文件）→ `writeResumeList`（读上一轮的 checkpoint，没有时当作 0；把第 N+1 行起写成本轮的清单；run.log 记一行 `backup: resume from …`）→ 归档清单 → 备份。checkpoint 的内容不是行号，或者超过了清单的行数（它描述的是别的清单）时，报错退出。
  - **会重复处理什么**：最后一个 checkpoint 之后已经处理过的行，续跑时再做一遍——成功的行再备份一次，失败的行重试一次，mismatch 的行在本轮的目录里再记一次。量最多是一个间隔里处理的行。checkpoint 之前的行不再处理；其中失败的行照旧用 `-backup-file <目录>/backup_failed.txt` 重试。续跑不会替它们重试，所以被杀过几次，就有几个目录的 `backup_failed.txt` 要各自重试，「最新一轮失败文件为空」不等于全部做完。
  - **`-resume-backup` 不经过 `run()`**：`main` 直接调用 `runBackup(cfg, bucket, "", dir, stdout)`，`run()` 的签名不变。
  - **回归钉**：行号追踪 `TestRowTrackerAdvancesOnlyPastHandledRows`、`TestRowTrackerConcurrentHandled`、`TestRowTrackerStaysSmallWhileARowIsStuck`、`TestRowTrackerMatchesASimpleTracker`、`TestRowTrackerJoinsTheRangesAroundARow`；三步顺序和 checkpoint 文件 `TestBackupCheckpointWriteFlushesResultsBeforeMovingTheRow`、`TestBackupCheckpointWriteKeepsTheOldRowWhenResultsCannotBeFlushed`、`TestBackupCheckpointsWriteWhileRunning`、`TestBackupCheckpointsStopWritesTheLastCheckpoint`、`TestBackupCheckpointsKeepRunningWhenResultsCannotBeFlushed`、`TestReadBackupCheckpoint`、`TestWriteCheckpointReplacesALeftoverTempFile`；清单 `TestCopyBackupListWritesTheWholeFile`、`TestCopyBackupListLeavesNoListWhenTheSourceCannotBeRead`、`TestPutBackupListRemovesTheCheckpointAfterTheNewListIsWritten`、`TestPutBackupListWritesTheRemovedCheckpointToDiskBeforeTheNewListAppears`、`TestPutBackupListGoesOnWhenTheDirectoryCannotBeFsynced`、`TestPutBackupListKeepsEverythingWhenWritingFails`、`TestWriteResumeListKeepsTheRowsAfterTheCheckpoint`、`TestWriteResumeListWithoutACheckpointStartsAtTheFirstRow`、`TestWriteResumeListRefusesACheckpointItCannotRead`、`TestWriteResumeListRefusesACheckpointBeyondTheList`、`TestWriteResumeListRefusesADirectoryWithoutAList`、`TestWriteResumeListInTheSameDirectoryReplacesListAndCheckpoint`；整条流程 `TestRunBackupResumeBacksUpOnlyTheRowsAfterTheCheckpoint`、`TestRunBackupResumeRefusesADirectoryWithoutAList`、`TestRunBackupWithAnEmptyList`、`TestFileSourceReportsAMalformedRowAsHandled`；真实进程 `TestBackupRunSurvivesKillAndResumesToEnd`（§7.6）。

30. **check-file 模式的 checkpoint 与续跑**（`-resume-check`；做法和不变量 29 相同，两种模式共用同一套代码；设计 `docs/superpowers/specs/2026-12-03-resume-check-design.md`）：
  - **每一轮的结果目录（`output_dir`）里有两样东西**：`check_list.txt`（本轮的清单：`-check-file` 时是输入文件的副本，`-resume-check` 时是上一轮清单里没做完的行）和 `check_checkpoint.txt`（一个行号 N：本轮清单的第 1 到第 N 行都已处理完；成功、失败、`mp.txt`、坏行都算处理完）。续跑时把最新一轮的结果目录传给 `-resume-check`，可以连续续跑多次。
  - **N 是「最早一个还没处理完的行」的前一行**，不是最后处理完的那一行；行号记录器（`rowTracker`）按连续区间记录，理由同不变量 29。
  - **一行处理完 = 它的结果行已经交给输出**。worker 在 `Checker.Handle` 返回之后才报告行号（`runCheckFile` 里包一层），坏行在写进 `parse_failed.txt` 之后由 `fileSource.onMalformed` 报告。
  - **写 checkpoint 的三步顺序固定**（`rowCheckpoints.write`）：取行号 → `Output.FlushAndSync()` → 写 `check_checkpoint.txt`（先写 `.tmp` 再改名）。理由同不变量 29。`FlushAndSync` 出错时这一次不写 checkpoint（run.log 记一条 `check: checkpoint not written`），检查照常进行。
  - **时机**：每 `check_checkpoint_interval_sec`（默认 60 秒）写一次，全部处理完之后再写最后一次（`Stop`）。每写成功一次，run.log 记一行 `check: checkpoint <路径>: row N`。**`checkpoints.Stop()` 必须在 `out.Close()` 之前**。
  - **换清单时的顺序固定**（`putRunList`）：同不变量 29，删掉的是本模式的 `check_checkpoint.txt`。扫描和 check-file 可以共用同一个不带时间戳的 `output_dir`：前者写 `list_checkpoint.txt`，后者写 `check_list.txt` 和 `check_checkpoint.txt`，互不覆盖（`TestScanAndCheckFileShareAnOutputDirectory`）。
  - **续跑之前确认上一轮的进程已经退出**（理由同不变量 29）。
  - **续跑的流程**（`runCheckFile`，`resumeCheck` 非空）：预检 → 检查上一轮的目录里有 `check_list.txt`，没有就报错退出（这一步在打开本轮的结果文件之前）→ `writeResumeList(prev, dir, checkRunFiles)` → run.log 记一行 `check: resume from …` → 检查。`-check-file` 和 `-resume-check` 都走 `runCheckFile`：`run()` 开头把 `-check-file` 转给它，`run()` 的签名不变；`main` 对 `-resume-check` 直接调用 `runCheckFile(cfg, bucket, "", dir, stdout)`。check-file 的清单不归档（备份归档清单是因为它是「备份了哪些对象」的记录）。
  - **会重复处理什么**：同不变量 29。续跑不替 checkpoint 之前的失败行重试，所以被杀过几次，就有几个目录的 `check_failed.txt` / `mp_check_failed.txt` 要各自重试。对象在两轮之间被改写的话，第二轮按它现在的样子查（HEAD 之后先比 ETag，不变量 17），结果和把这一行重新跑一遍相同。
  - **输入清单打不开**：`-check-file` 在复制清单那一步就结束——报错、不处理任何对象、不打印汇总、不留 `check_list.txt`，退出码 1。读到一半出错时照旧：先处理已读入的行、打印汇总，再以退出码 1 结束。
  - **回归钉**：共用的代码由不变量 29 列的那组测试覆盖。check-file 这边：`TestRunCheckFileKeepsItsListAndCheckpoint`、`TestRunCheckFileAMalformedRowIsHandled`、`TestRunCheckFileUnreadableInputFailsTheRun`、`TestRunCheckFileResumeChecksOnlyTheRowsAfterTheCheckpoint`、`TestRunCheckFileResumeRefusesADirectoryWithoutAList`、`TestRunCheckFileResumeRefusesACheckpointThatIsNotARow`、`TestRunCheckFileResumeRefusesACheckpointPastTheList`、`TestRunCheckFileWithAnEmptyList`、`TestScanAndCheckFileShareAnOutputDirectory`、`TestLoadConfig_CheckCheckpointIntervalSec`、`TestPrintConfigNamesTheCheckCheckpointInterval`；真实进程 `TestCheckFileRunSurvivesKillAndResumesToEnd`（§7.5 末尾）；命令行 `TestCommandLineNamesTheRetryAndResumeFlags`（`command_line_test.go`：`-check-file` 与 `-resume-check` 互斥、`-resume-check` 被接受）。

31. **多账户逐桶扫描与补完**（`batch.go`；设计 `docs/superpowers/specs/2026-12-19-batch-accounts-design.md`）：
  - **配置**：密钥只从 `accounts` 读（每项 `ak`、`sk`、`buckets`），最外层的 `ak`、`sk` 已经去掉，旧配置启动报错。`validateAccounts` 检查四件事：至少一项；每项的 `ak`、`sk`、`buckets` 填全；桶名能当目录名（不是空、`.`、`..`，不含 `/`、`\`；这是工具自己的检查，aws-sdk-go-v2 不拒绝这些名字）；同一个桶名只出现一次。`Config.AK`、`Config.SK` 由 `forBucket` 按桶填入。
  - **扫描运行**：不带六个单桶参数的运行（`-c`，可带 `-bkt`、`-prefix`）。每个桶在运行目录下的 `<桶名>/` 里处理，这个目录对扫描来说就是 `output_dir`：里面的文件和单桶扫描完全相同，没有新增文件（`run` 的扫描部分移成的 `scanBucket` 原样运行，它的 `cfg.OutputDir` 指向这个目录）。运行目录里有 `run.log`（账户、每个桶的结果行、按账户分组的汇总）和 `prefix.txt`（这次运行用的前缀，只在新的运行开始时写，而且是新的运行最先写出的文件，比 `run.log` 还早：只有 `prefix.txt`、还没有 `run.log` 的目录不算一次运行的目录，`-resume-dir` 会拒绝它），以及 `ownerIds.txt`（owner 列表，见下一条）。处理一个桶之前先删掉它目录里上一次的结果（`clearBucketResults`：根目录的结果和进度文件，以及各 owner 目录下的 `.txt`；`run.log` 和 `.log` 留着），再检查桶能不能访问。
  - **owner 列表 `ownerIds.txt`**（`writeOwnerIDs`，用户 2026-12-19 要求；设计 `docs/superpowers/specs/2026-12-19-owner-ids-design.md`）：每次执行在这次处理的桶都处理完之后、写汇总之前，读每个桶目录 `<运行目录>/<桶>/` 下面的子目录，把子目录名当作 ownerId，去重后按字符串顺序（逐字节比较，所以 `_unknown` 排在小写字母开头的 ownerId 前面）一行一个写进 `<运行目录>/ownerIds.txt`。**每次执行一开始、处理任何桶之前，先删除 `<运行目录>/ownerIds.txt`**（用户 2026-12-19 定：这个文件里保存的必须是目录的现状）。所以它只在一次执行走到最后之后才存在，内容就是那一刻各桶目录的状态；运行中途停下（例如存储不应答）的执行走不到写的那一步，这时没有这个文件。删不掉时（例如那个位置上是一个非空的目录）运行在处理任何桶之前报错结束，错误里带着文件的路径。**每个子目录都算，不看里面有没有结果文件**（用户定的：从头的扫描会留下上一轮的空目录，这些目录名也在列表里）。**`_unknown` 也写进去**（用户定的：看到它就知道有对象没有 owner）。默认配置（`is_success_log: false`、`multipart_check_mode: 0`）下正常的普通对象不记录、多段对象都记在 `mp.txt` 里，所以对象全部是正常的普通对象的 owner 没有目录、不在列表里，而有多段对象的 owner 有目录、在列表里——**在列表里不说明这个 owner 的对象有问题**。`is_success_log: true` 时，有正常普通对象的 owner 也有目录。列的范围是**这次执行处理的桶**：带 `-bkt` 时只有这一个桶的目录，文件里也就只有它的 owner；用 `-resume-dir` 补完全部桶之后，文件覆盖这次运行里所有桶的目录，其中有前几次执行留下的。一个目录都没有时写出空文件。写成后运行目录的 `run.log` 记一行 `ownerIds.txt: N owners`。读不了某个桶的目录或写不出文件时，记一行 `ownerIds.txt: not written err=<原因>`，运行以退出码 1 结束、不写汇总（每个桶自己的结果行已经在 `run.log` 里）。
  - **检查桶时的两种结果**：存储给了应答但拒绝（错误里带 HTTP 状态码，例如 403、404、5xx）→ 这个桶记 `not_scanned err=…`，继续下一个桶；存储没有应答（没有一个节点应答）→ 整次运行停下并报错。一次执行的第一个桶要求所有节点都应答；之后的桶只要有一个节点应答就继续，不应答的节点记在这个桶自己的 `run.log` 里（不变量 27）。区分的办法是 `extractHTTPStatusCode(err) != 0`，判断写在外层（`scanStopped`）。
  - **一个桶做完的条件**（`scanBucketDone`，只看它目录里已有的文件，不新增用来判断的文件）：① `list_checkpoint.txt` 是空文件——没有没做完的目录，也就是列举做完、列出来的对象都检查过，并且结果已经在磁盘上（快照在结果写到磁盘之后才写；扫描进行中的快照不会是空的）；② `check_failed.txt` 和 `mp_check_failed.txt` 是空的或者不存在（`mp_check_failed.txt` 默认配置下不会创建）；③ 没有做到一半的重查（`recheckInProgress`：没有 `check_list.txt`，或者 `check_checkpoint.txt` 的行号不小于 `check_list.txt` 的行数；数不出行数时算作在进行）。
  - **名为 `run.log`、`prefix.txt` 或 `ownerIds.txt` 的桶不能在扫描运行里处理**：它的结果目录会和运行目录里这三个文件之一同名。`runScanBatch` 在写任何文件之前拒绝并说明原因；这样的桶可以用六个单桶参数处理。
  - **补完 `-resume-dir <运行目录>`**（`finishBucketInRun`）：重复执行到退出码为 0。运行目录里必须有能读出来的 `prefix.txt`（`readScanPrefix`）：没有这个文件、读不出来、或者内容不是工具写出的转义形式，都报错退出、不处理任何桶，因为不知道这次运行当初用的前缀。**命令自己不循环，每次执行每个桶每一类最多做一轮，这一轮里新出现的失败留给下一次执行**（用户 2026-12-19 定；有的失败重试多少次都还在，例如对象已被删）。对一个没做完的桶依次做：
    1. 列举：`list_checkpoint.txt` 是空文件 → 不再列举；不是空的并且能读出来（`checkpointUsable`，只读文件、不排队）→ 从它接着扫，之前先删掉 `list_failed.txt`（里面的目录都会被重新列到，留着会让下一轮把旧的失败再重试一遍）；不存在或读不出来（例如最后一行不完整）→ 删掉旧的结果，从头扫描，范围取 `prefix.txt` 里的前缀；读不出来时在桶自己的 `run.log` 里记一行原因（几小时的进度被丢掉时要能查到）。从头扫描之后这次执行不再重查。运行开始后加进 `accounts` 的桶在运行目录里还没有目录，也走这一条：建好它的目录后用 `prefix.txt` 里的前缀从头扫描，其他桶照常按各自的进度处理；不在配置里的桶不会被处理（`TestResumeListsABucketAddedToTheAccountsFromTheBeginning`）。
    2. 重查的准备：没有做到一半的重查、而两个失败文件不为空时，用 `putRunList` 把它们的行写成新一轮的 `check_list.txt`，再删除这两个文件。**必须用 `putRunList`**：它会删掉上一轮的 `check_checkpoint.txt`；留着它，新一轮的清单比它短时会报「checkpoint 超过了清单的行数」而且每次都报，比它长时会跳过前面几行，而这些对象的失败记录已经删掉，桶会被错判成做完。复制时文件最后一行没有换行符的（被杀时写了一半）丢掉，并在桶的 `run.log` 里记一行；后面已经追加过行的半行是单独的一条短行，抄进清单后进 `parse_failed.txt`（不变量 19）。
    3. 第 1 步决定的列举。
    4. 做到一半的重查（包括第 2 步开始的）：`checkFileBucket` 以桶目录为续跑的目录。重查用的是桶目录里已有的那份清单：从行号记录的下一行接着查，清单不改写，行号沿用清单里的编号。重查的结果按失败行里的 owner 写进该 owner 的目录（不变量 13）；`ok_objects.txt`、`ok_mp.txt` 和扫描一样由 `is_success_log`、`is_multipart_success_log` 决定。
    「重查是否在进行」要数清单的行数，清单可能有几百万行，所以在一个桶的一次执行里只在开头判断一次（`finishBucketInRun` 里的 `rechecking`），之后沿用：开始了新一轮重查就是进行中，重查做完就是不在进行中。`bucketDone(bucketDir, rechecking)` 是带着这个判断的「做完的条件」。
    顺序固定为「准备重查」在「列举」之前：接着扫时新列出来的对象里检查失败的会写进新的 `check_failed.txt`，不在这次执行里重查。
  - **运行记录**：`run.log` 每行以时间开头。这次运行在某个桶上中途停下时（存储没有应答、结果文件建不了等），写一行 `bucket=X stopped err=…`。`=== accounts ===` 后每个账户一行（`account=<序号> ak=<AK> sk=*** buckets=[…]`），然后一行 `run=new dir=<目录> prefix=<前缀>` 或 `run=resume dir=<目录> prefix=<前缀>`，说明这次执行是新的运行还是补完；每个桶处理完时写它的结果行。补完时，一个桶开始列举之前有一行 `bucket=X listing: go on from list_checkpoint.txt` 或 `bucket=X listing: from the beginning`（新的运行和从头重扫都是后者），开始重查之前有一行 `bucket=X checking: new round from check_failed.txt and mp_check_failed.txt` 或 `bucket=X checking: go on with the round in progress`；这些行和每个桶的结果行一样，也打到终端上。桶自己的 `run.log` 和终端上，每个桶在一次执行里只有一个配置快照和一个汇总：只列举或只重查时，这一步自己打印；两步都做时，配置由列举那一步打印（`recheckWithBucketLog` 的 `alone` 为假时不打印），汇总合成一个（`printBucketSummary`），`=== summary ===` 下面先列 `listing and checking:` 的数字，再列 `recheck:` 的数字。所有桶处理完之后写一行 `ownerIds.txt: N owners`（见上面的 owner 列表），最后 `=== batch summary ===` 按账户分组再写一遍，末行 `buckets=N ok=A not_ok=B`（`skipped` 算在 `ok` 里）。结果行：`bucket=X scan <ok|failed> <数字>`（扫描的汇总数字，`snapshotValues`）、`bucket=X recheck <ok|failed> <数字>`（重查的汇总数字；同一次执行里既列举又重查的桶两行都有）、`bucket=X skipped`、`bucket=X not_scanned err=…`。**数字只属于这一次执行，不把几次执行相加**（用户 2026-12-19 定：和 delete_marker_list_tool 相同）。进度行只写到终端和桶自己的 `run.log`。
  - **退出码**：所有桶是 `ok` 或 `skipped` 时 0；否则 1，错误形如 `2 of 4 buckets are not ok; to finish them run again with -resume-dir <目录>`。`ownerIds.txt` 删不掉（处理任何桶之前就停下）、读不出来或写不出来时也是 1，错误里带着 `ownerIds.txt`；这时再执行一次 `-resume-dir` 会把已经做完的桶记为 `skipped`，并再写一次这个文件。`-resume-dir` 给的目录的 `run.log` 里没有 `=== accounts ===` 时报错、什么都不动（`isScanRunDir`；桶自己的目录也有 `run.log`，但没有账户列表）。`-resume-dir` 不能和 `-prefix` 一起用。
  - **六个单桶参数**（`-list-file`、`-check-file`、`-backup-file`、`-resume-list`、`-resume-check`、`-resume-backup`）必须和 `-bkt` 一起用，只处理这一个桶，结果直接写在 `output_dir`（备份是 `backup_output_dir`）下，不多一层桶目录（用户 2026-12-19：先保持）。它们可以从某个桶的子目录里读文件。
  - **回归钉**：配置 `TestLoadConfig_Accounts`、`TestLoadConfig_AccountsRequired`、`TestConfig_BucketsInConfigOrder`；数字 `TestScanBucketReturnsItsSummaryNumbers`、`TestScanBucketReturnsNoNumbersWhenItCannotStart`、`TestCheckFileBucketReturnsItsSummaryNumbers`、`TestSnapshotValuesMatchTheSummary`（`scan_bucket_test.go`）；扫描运行 `TestScanBatch*`（`batch_test.go`）；补完 `TestResume*`（同上）；命令行 `TestCommandLineNeedsBktForTheSingleBucketFlags`、`TestCommandLineRefusesABucketNotInAccounts`、`TestCommandLineRefusesResumeDirWithPrefix`（`command_line_test.go`）；审查后补的 `TestResumeSaysWhyTheProgressFileIsNotUsed`、`TestScanBatchWritesWhyItStopped`、`TestCheckpointUsableReadsWithoutQueuing`、`TestResumeStopsWhenTheStorageDoesNotAnswer`、`TestResumeKeepsTheCheckpointOfABucketTheStorageRefuses`、`TestResumeOnlyBucket`、`TestScanPrefixRoundTrips`、`TestStartRecheckRoundTakesTheRowsOfBothFailuresFiles`、`TestResumeFinishesARecheckWhoseFailuresWereNotYetRemoved`、`TestScanBatchSaysWhetherItIsANewRunOrAResume`、`TestScanBatchRefusesABucketNamedLikeTheRunsOwnFiles`、`TestResumeRefusesARunDirectoryWithoutItsPrefix`、`TestScanBatchWritesThePrefixBeforeTheRunIsKnown`、`TestScanPrefixIsReadBackOrRefused`；owner 列表 `TestWriteOwnerIDs*`、`TestScanBatchListsTheOwnersOfItsBuckets`、`TestScanBatchOwnerIDsListOnlyTheBucketsOfTheExecution`、`TestResumeOwnerIDsIncludeTheDirectoriesOfEarlierExecutions`、`TestScanBatchStopsWhenTheOwnerListCannotBeWritten`（同上）；重查的 owner 和成功记录 `TestResumeRecheckWritesUnderTheObjectsOwner`、`TestResumeRecheckThatFailsAgainKeepsTheOwnerInTheRow`、`TestResumeRecheckFollowsTheSuccessLogSwitches`（同上）；补完时先说明要做什么 `TestResumeSaysWhatItDoesBeforeItDoesIt`、一个桶一次执行只有一个配置和一个汇总 `TestScanBatchWritesOneConfigAndOneSummaryForABucket`（同上）；真实进程 `TestBatchScanRunSurvivesKillAndResumesToEnd`（`batch_kill_test.go`，见 §7.7）。

32. **多账户逐桶备份与补完**（`batch_backup.go`；设计 `docs/superpowers/specs/2026-12-19-batch-backup-design.md`）。备份运行是把一次扫描运行查出的损坏对象按桶备份的运行：输入是扫描运行的目录（`-backup-dir`），每个桶的清单从扫描目录里读出来，每个源桶写进它自己的备份桶；没做完的用 `-resume-dir` 补完。备份一个桶的代码不变（不变量 29）。
  - **配置 `backup_buckets`**：源桶名到备份桶名的映射（`ab: ab_backup`），每个源桶配自己的备份桶。对象按原来的对象名写入，两个源桶共用一个备份桶时同名的对象会互相覆盖，而且两次都记成成功。`Config.BackupBucket` 不从文件读：`forBucket` 把这个桶在 `backup_buckets` 里的备份桶填进去，单桶的 `-backup-file`、`-resume-backup` 也从这里取。检查有三个：
    1. `accounts` 里的两个源桶不能映射到同一个备份桶（`checkBackupBuckets`，报 `backup_buckets: buckets "ab" and "cd" both back up into "ab_backup"`）。
    2. 备份桶不能是 `accounts` 里的桶（同一个函数，报 `backup_buckets: bucket "ab" backs up into "cd", which is one of the buckets of accounts`；否则备份会把那个源桶里同名的对象盖掉）。这两个检查看的是整份映射，值为空的条目和源桶不在 `accounts` 里的条目跳过。单桶的 `-backup-file`、`-resume-backup` 由 `main` 在启动时检查（同时要求 `-bkt` 的桶有备份桶），不满足是用法错误，退出码 2；备份运行在 `startBackupBatch` 里、补完在 `finishBackupBatch` 里检查，都在写任何文件之前，不满足是运行的错误，退出码 1。
    3. 清单里有行的桶必须在映射里，没有的话这个桶记 `not_backed_up`、别的桶照常（见下面「新的运行里对一个桶的处理」）。清单是空的桶不需要备份桶。

    `backup_output_dir` 没配时，`-backup-file`、`-backup-dir`、`-resume-backup` 都是在 `main` 里的用法错误（退出码 2）。读源桶和写备份桶用源桶所属账户的密钥（`forBucket` 填的 `AK`、`SK`），所以备份桶要建在这个账户能写的位置。
  - **配置 `create_backup_bucket`**（2026-12-22 加，默认关闭）：开启后，每次备份开始之前先确认每个要写入的备份桶存在。单桶的 `-backup-file`、`-resume-backup` 在 `runBackup` 里做；备份运行和它的补完在 `runBackupBatch` 里做，在合并清单和逐个桶备份之前。做法是 `createBackupBucketIfMissing`（`main.go`）：对备份桶发 HEAD，存储回答 404 才创建，用的是源桶所属账户的密钥，建桶请求不带区域信息。只把 404 当作「桶不存在」：AWS 文档的 HeadBucket 一页写明，桶不存在和没有权限访问都可能得到 400、403 或 404。HEAD 或创建得到别的应答时整次备份停下，备份运行的 `run.log` 记一行 `bucket=X stopped err=…`，这时还没有写任何文件。创建成功时记一行 `bucket=X backup bucket Y was not there and was created`。`backup_buckets` 里没有备份桶的桶不创建，照旧记 `not_backed_up`。关闭时行为不变。回归钉：配置 `TestLoadConfig_CreateBackupBucket`、`TestPrintConfigNamesTheCreateBackupBucketSwitch`（`config_test.go`）；建桶 `TestBackupBatchCreatesABackingBucketThatIsNotThere`、`TestBackupBatchLeavesABackingBucketThatIsNotThereAlone`、`TestBackupBatchStopsWhenABackingBucketCannotBeCreated`、`TestResumeBackupCreatesABackingBucketThatIsNotThere`、`TestBackupBatchCreatesNoBucketForABucketWithoutOne`（`batch_backup_test.go`）、`TestRunBackupCreatesABackingBucketThatIsNotThere`、`TestRunBackupLeavesABackingBucketThatIsNotThereAlone`（`main_backup_test.go`）。只在假 S3 上验证过，私有存储能不能建桶、建出来的桶归谁，没有实测。
  - **新的运行分两步，第二步在第一步全部做完之后才开始**（用户 2026-12-19 定；`runBackupBatch`，`resume` 为假）：第一步给配置里的每个桶（`-bkt` 给了就是那一个）合并清单，按配置的顺序；第二步逐个桶备份，一个桶做完才开始下一个。`run.log` 里第一行 `bucket=X start` 出现，就说明每个桶的清单都已合并好；**从这一刻起这次运行不再读扫描目录**，以后每次补完也不读。合并某个桶的清单出错时整次运行停下（`bucket=X stopped err=…`），这时还没有备份任何对象，用 `-backup-dir` 重新开始；合并做到一半被杀的运行同样重新开始，不补完。
  - **合并清单的规则**（`mergeBucketList` → `mergeScanRows`）：读 `<扫描目录>/<桶名>/` 下面的每个子目录，都当作 owner 目录，按目录名的字符串顺序（所以 `_unknown` 排在小写字母开头的 owner 前面）；桶目录下的文件（`run.log`、`list_checkpoint.txt` 这些）不读。每个目录里先读 `corrupted_objects.txt`，再读 `corrupted_mp.txt`，哪个不存在就跳过（这两个文件有了第一行才创建，`multipart_check_mode: 0` 时只有第一个）。**行原样抄过去：不解析、不排序、不去重**。扫描被杀后续跑时重查过的对象会在清单里出现两次，就备份两次，被相同的字节覆盖；扫描被杀时留下的半行自成一行的短行（不变量 19），抄进清单后由读行的代码送进 `parse_failed.txt`；它后面的行是完整的，照常备份。某个文件的最后一行没有换行符的（扫描被杀时写了一半）不抄，在桶自己的 `run.log` 里记一行 `<文件名> ends with a torn row (it has no newline; the process stopped while writing it); the row is left out of the retry`。扫描目录里没有这个桶的目录时写一份空清单。清单用 `putRunList` 写（不变量 29），所以要么完整、要么不存在。读扫描目录只读文件，不给存储发请求。例子：扫描目录里 `ab/owner_a/` 有 60 行的 `corrupted_objects.txt` 和 4 行的 `corrupted_mp.txt`，`ab/owner_b/` 只有 40 行的 `corrupted_objects.txt`，`ab/_unknown/` 有 2 行，合并出来的 `ab/backup_list.txt` 是 106 行，`_unknown` 的 2 行在最前。
  - **固定的顺序和理由**：
    1. `startBackupBatch` 的检查都在写任何文件之前：`-backup-dir` 的目录是扫描运行的（`isScanRunDir`）、它不是 `backup_output_dir` 这个目录（`sameDirectory`：`os.Stat` 加 `os.SameFile`，写法不同但指向同一个目录的也算相同）、要处理的桶里没有名为 `run.log` 或 `scan_dir.txt` 的（它的结果目录会和运行目录自己的文件同名）、`backup_buckets` 通过上面前两个检查。被拒绝的运行不留任何文件。其中「不是 `backup_output_dir`」的理由见下一条。
    2. 先删旧的清单，再合并第一份：`startBackupBatch` 对每个要处理的桶调 `clearBackupResults`，删掉桶目录里旧的 `.txt` 和 `.txt.tmp`（`.log` 留着），然后才合并清单。`output_dir_timestamp: false` 时目录是固定的，里面留着上一次备份运行的清单；不删的话，这次运行在清单合并完之前被杀时，还没轮到的桶带着上一次的 `backup_list.txt`，`-resume-dir` 会把它当成这一次合并好的。同一个理由也要求 `-backup-dir` 的目录不能就是 `backup_output_dir`：那样删掉的是扫描运行自己的结果文件（每个桶目录下的 `list_checkpoint.txt`、`check_failed.txt` 等）。默认的时间戳目录是新的，删不到东西。
    3. `scan_dir.txt`（扫描目录的绝对路径）在打开运行目录的 `run.log` 之前写出。写它是因为以后的执行不知道当初命令行里扫描目录在哪里，而补完时如果有桶没有清单，报错里要给出重新开始的命令 `-backup-dir <扫描目录>`（没有这个文件时这句话到 `-backup-dir` 为止，后面没有目录）；它不用来读任何文件，补完不靠它找扫描目录。先写它、后写 `run.log`，所以只有 `scan_dir.txt`、还没有 `run.log` 的目录不算一次备份运行的目录，`-resume-dir` 会拒绝它。
    4. 轮到一个桶时只记它结果的最后一行（`runBackupBatch`）：这个桶的 `scan not finished` 那一行在合并它的清单时就已经写过。原因是那时查出来的，按桶记在 `reasons` 里，轮到这个桶时放进它的结果（`bucketResult.ScanUnfinished`、`ScanDir`）；汇总里写这个桶的全部行（`logGroupedResults` 用 `lines()`），所以这一行在汇总里再出现一次。
    5. 一个桶的备份用的是桶目录里已有的那份清单：`backupWithBucketLog` 调 `backupBucket(bcfg, bucket, "", "", true, …)`（`listInPlace`），从行号记录的下一行做起，没有行号记录时从第 1 行做。清单只在两种情况下写：新的运行合并清单时，以及开始重试一轮时换成 `backup_failed.txt` 里的行（上一条的顺序）。接着做的时候清单不改写，行号记录沿用清单里的编号，所以它和清单始终说的是同一份清单，「先删行号记录、再换清单」只发生在开始重试一轮时。归档到备份桶的是整份清单（`.backup_lists/backup_list_<时间戳>.txt`）。清单要么完整、要么不存在；开始重试一轮之后，它的行数是失败的行数，不是最初合并出来的行数。
  - **读到扫描没做完的桶**（用户 2026-12-19 定：不等扫描做完，扫描目录里已经有多少行就备份多少行）：合并一个桶的清单之前，`scanNotFinishedReason` 按不变量 31 的三个做完条件（`scanBucketDone`）判断这个桶的扫描做完没有，没做完的说出第一个没满足的条件。原因和提醒再备份一次的命令写成一行（`scanNotFinishedLine`），记在这次运行的 `run.log` 里，也记在这个桶自己的 `run.log` 里（`noteInBucketLog`）：`bucket=<桶名> scan not finished: <原因>; the rows read are those the scan had written so far — back the bucket up again with -bkt <桶名> -backup-dir <扫描目录> once its scan is finished`。原因是下面四种里遇到的第一个：扫描目录里没有这个桶的目录（`no results of a scan in <目录>`）；`list_checkpoint.txt` 不是空文件或者不存在（`the listing of its scan is not done`）；`check_failed.txt` 或 `mp_check_failed.txt` 不为空（`objects whose check failed are not rechecked`）；有重查做到一半（`a recheck of its scan is in progress`）。备份照做，退出码不变，汇总末行的 `scan_unfinished` 是这样的桶的个数。只有新的运行合并清单，所以只有开始的那次执行有这一行，补完的执行里 `scan_unfinished` 是 0。这样的桶以后还会查出新的损坏对象，扫描做完后要用 `-bkt <桶名> -backup-dir <扫描目录>` 再备份一次（一次新的运行，整个桶再传一遍）。
  - **一个桶做完的条件**（`backupState.done`，只看它目录里已有的文件）：① `backup_checkpoint.txt` 的行号不小于 `backup_list.txt` 的行数（没有行号文件算 0），即清单里的行都处理完了；② `backup_failed.txt` 没有行或者不存在。`mismatch.txt` 和 `parse_failed.txt` 不影响，数量在结果行的 `backup_mismatch`、`parse_failed` 里。**读状态（`readBackupState`）本身有四种出错**，整次运行停下（`bucket=X stopped err=…`），这个桶既不跳过也不接着做：清单数不出行数；行号记录的内容不是行号；行号比清单的行数大——它描述的是别的清单（整机断电时目录没写到磁盘、或者手工改过的目录才会这样，被杀不会），接着做会跳过清单里的行，单桶的 `writeResumeList` 对同样的状态也是拒绝；`backup_failed.txt` 不是不存在、却 stat 不了（例如没有权限）——只有「不存在」才当作没有失败的行，别的原因不把这个桶当成做完的。
  - **新的运行里对一个桶的处理**（`runBackupBatch` → `backUpBucket`）：先记 `bucket=<桶名> start`。这个桶的目录对备份来说就是 `backup_output_dir`。清单是空的：不备份、不发请求，结果是 `ok` 加一行都是 0 的数字（`read=0 …`）。清单有行而映射里没有这个桶：`not_backed_up`（`notBackedUp`，原因 `backup_buckets has no backup bucket for bucket <桶名>, which has <N> rows to back up`），清单留着，补上配置后 `-resume-dir` 把它当作做到一半的备份从第 1 行做。否则经 `backupWithBucketLog`（处理期间这个桶的配置快照、进度行、汇总和 `log` 包的行写到终端和桶自己的 `run.log`；快照里 `backup_output_dir` 和 `resume_backup` 两项都是这个桶的目录，扫描目录不在快照里）调 `backupBucket`：检查源桶 → 清单归档到这个桶的备份桶 → 逐行处理 → 最后一次行号记录。出错时分两种（`backupStopped`，和扫描运行的 `scanStopped` 相同）：错误里带 HTTP 状态码，即存储应答了但拒绝了（检查源桶时的 403、404、5xx；或往备份桶写时被拒绝，最常见的是清单归档，它是往备份桶写的第一个请求）→ 这个桶记 `not_backed_up`，接着下一个桶，解决之后 `-resume-dir` 接着做；没有状态码（没有一个节点应答）→ 整次运行停下。一次执行的第一个桶要求所有节点都应答；之后的桶只要有一个节点应答就继续，不应答的节点记在这个桶自己的 `run.log` 里（不变量 27）。备份正常结束后再读一次状态，做完是 `ok`，否则 `failed`（有行失败）。
  - **补完 `-resume-dir <备份运行目录>`**（`finishBackupBatch`，可以带 `-bkt`）：重复执行到退出码为 0。**只看备份目录，不读扫描目录**。`main` 按目录里 `run.log` 的内容分辨：有一整行 `=== backup accounts ===`（`isBackupRunDir`）就是备份运行，交给 `finishBackupBatch`；否则交给扫描运行的 `runScanBatch`（它要求 `=== accounts ===`）。开始之前依次检查，任何一项不满足就报错退出、不处理任何桶、不动任何文件：目录是备份运行的；这次要处理的每个桶的目录里都有 `backup_list.txt`（有桶没有时，目录里的样子分不清是哪一种，所以错误里两种都写、各配一条命令：运行在清单合并完之前被杀、还没有备份任何对象，`start the run again with -backup-dir <扫描目录>`，带 `-bkt` 启动的带上同一个；或者这个桶不在这次运行里——运行当初是带 `-bkt` 启动的，或者桶是运行开始之后才加进 `accounts` 的——用 `-bkt <桶名> -backup-dir <扫描目录>` 单独备份它，其他桶一个桶执行一次 `-resume-dir <备份目录> -bkt <桶名>`；命令里的扫描目录取自 `scan_dir.txt`，读不出来时写 `<scan dir>` 并在错误里说明；单独备份在默认的时间戳目录下是另一次运行、有自己的目录，原目录不带 `-bkt` 就补不完，恢复时两个目录的 `backup_ok.txt` 都要用；清单在、但因为不存在以外的原因 stat 不了（例如没有权限）时报的是那个错误，不带这两条命令）；`backup_buckets` 通过上面前两个检查。然后 `runBackupBatch` 对每个桶先记 `bucket=X start`，再交给 `finishBackupBucketInRun`，依次判断：
    1. 读状态时出错（清单数不出行数、行号记录的内容不是行号、行号超过了清单的行数，见上面「一个桶做完的条件」）：整次运行停下。
    2. 做完的：`skipped`，没有说明行，文件不动。
    3. 没做完，而映射里没有这个桶（两次执行之间配置可能改过）：`not_backed_up`。这一步在写任何说明行、动任何文件之前，清单和失败文件保持原样。
    4. 行号小于清单的行数：做到一半被杀。记一行 `bucket=X backup: go on from row <N>`（N 是行号加 1），接着做。
    5. 行号不小于清单的行数而 `backup_failed.txt` 有行：重试一轮。先记一行 `bucket=X backup: new round from backup_failed.txt`，再由 `startRetryRound` 把失败文件里的行写成新的清单、删掉失败文件，从第 1 行做。说明行在工作之前（和扫描运行补完时的 `bucket=X checking: …` 一样），所以一轮开不了时 `run.log` 里先看到这一行、再看到 `bucket=X stopped err=…`。这一轮里新出现的失败留给下一次执行，命令自己不循环（理由同不变量 31）。

    说明行和结果行一样也写到终端上。第 4、5 种之后同样经 `backUpBucket` 备份，它再检查一次映射。**每次执行，每个桶最多往前做一轮**。
  - **重试一轮的顺序固定**（`startRetryRound`）：先用 `putRunList` 把 `backup_failed.txt` 的行写成新的 `backup_list.txt`，成功之后才删掉 `backup_failed.txt`。必须用 `putRunList`：它会删掉上一轮的 `backup_checkpoint.txt`，留着的话新清单比它短时每次都报「checkpoint 超过了清单的行数」，比它长时会跳过前面几行，而这些对象的失败记录已经删掉，桶会被错判成做完。先写清单、后删失败文件：中间被杀时这些行同时在新清单和失败文件里，下一次执行按「做到一半」接着做，之后失败文件里的旧行再重试一次——重复，不漏；反过来先删失败文件，中间被杀时这些行两边都没有了，桶会被错判成做完。新清单写不出来时失败文件保留（`TestResumeBackupKeepsTheFailuresFileWhenTheNewListCannotBeWritten`）。复制时最后一行没有换行符的丢掉，在桶的 `run.log` 里记上面那行说明。失败文件是空文件或者不存在时什么都不做；因为不存在以外的原因 stat 不了时整次运行停下（和 `readBackupState` 一样，只有「不存在」才算没有失败的行）。
  - **运行记录**：运行目录的 `run.log` 每行以时间开头（`logBatchf`），错误信息里的换行换成空格（`errorOnOneLine`），一条记录只占一行。第一行 `=== backup accounts ===`，然后每个账户一行（`account=<序号> ak=<AK> sk=*** buckets=[…]`），一行 `run=new dir=<目录> scan_dir=<扫描目录的绝对路径>` 或 `run=resume dir=<目录> scan_dir=<scan_dir.txt 的内容>`（补完时目录里没有 `scan_dir.txt` 就是 `scan_dir=`，后面是空的），说明这次执行是新的运行还是补完；然后是每个桶的行：`bucket=X scan not finished: …`（只有新的运行）、`bucket=X start`、说明行（只有补完）、结果行。所有桶处理完之后写 `=== batch summary ===`，按账户分组把每个桶的行再写一遍，末行 `buckets=N ok=A not_ok=B scan_unfinished=K`（N 是这次执行处理的桶数，A 是 `ok` 和 `skipped` 的个数，B 是其余的，K 是合并清单时扫描没做完的桶数）。结果行：`bucket=X backup <ok|failed> <数字>`（这个桶这次执行的汇总数字，`snapshotValues` 的 `ModeBackup`）、`bucket=X not_backed_up err=…`、`bucket=X skipped`。这次执行在某个桶上中途停下时写一行 `bucket=X stopped err=…`，没有汇总。**数字只属于这一次执行，不把几次执行相加**。进度行只写到终端和桶自己的 `run.log`。
  - **退出码**：所有桶是 `ok` 或 `skipped` 时 0；否则 1，错误形如 `1 of 4 buckets are not ok; to finish them run again with -resume-dir <目录>`。读到扫描没做完的桶不影响退出码。运行开始后的任何错误（存储没有应答、合并清单出错、目录不对、检查不过）都是 1。命令行的错误是 2：`-backup-dir`、`-resume-dir` 和其他指定文件或目录的参数互斥，两者都不能和 `-prefix` 一起用，`-bkt` 要在 `accounts` 里，`-backup-dir` 要配 `backup_output_dir`。
  - **使用上要知道的**（设计第 13 节）：补完之前确认上一次执行已经退出（两次执行同时进行会写同名的临时文件）；整机断电后 `backup_checkpoint.txt` 的内容不是行号、或者行号比清单的行数大时，每次 `-resume-dir` 都报错，删掉这个文件再补完，从清单第 1 行重做、不会漏；合并清单时被杀的运行重新开始，不补完；扫描目录在清单合并完之前不能动，之后这次运行不再读它，但恢复对象时要用它查每个对象原来的 owner（备份里不记 owner），建议一直留着；读到扫描没做完的桶以后要再备份一次；备份运行被 kill -9 时同样在备份桶遗留未完成的分段上传（§7.6）；两次执行之间改了配置，已经做完的桶仍然跳过；恢复出来的对象属于谁不在设计里——私有存储按上传者记对象的归属是推断（从一个桶里有多个 owner 推出来的），没有验证过，用源桶账户的密钥写回去的对象属于这个账户，不是对象原来的 owner。
  - **验证范围**：备份运行只在假 S3 上验证过（单元测试和 §7.8 的真实进程测试），私有存储上没有跑过（设计第 16 节）。
  - **回归钉**：配置 `TestLoadConfig_BackupBuckets`、`TestCheckBackupBucketsRefusesATargetUsedTwice`、`TestCheckBackupBucketsRefusesATargetThatIsASourceBucket`、`TestCheckBackupBucketsAcceptsWhatItShould`、`TestCheckBackupBucketsIgnoresASourceOutsideAccounts`（`config_test.go`）；数字 `TestBackupBucketReturnsItsSummaryNumbers`、`TestBackupBucketReturnsNoNumbersWhenItCannotStart`、`TestSnapshotValuesPutTheBackupNumbersInOrder`（`scan_bucket_test.go`）；合并清单 `TestMergeScanRowsJoinsTheCorruptedFilesOfEveryOwner`、`TestTheScanWritesTheFilesTheMergeReads`（扫描写出的两个文件名就是合并读的名字：`output.go` 里是字面量、`batch_backup.go` 里是常量，只改一边的话每个清单都会是空的、每个桶都 `ok read=0`，别的测试都是用合并的常量摆扫描文件的，发现不了）、`TestMergeScanRowsKeepsTheRowsAsTheyLie`（不排序、不去重：owner 目录按名字、文件里按扫描写的顺序，重复的行照抄）、`TestMergeScanRowsMakesAnEmptyListWithoutRows`、`TestMergeScanRowsDropsATornLastRow`、`TestMergeScanRowsLeavesNoListWhenAFileCannotBeRead`、`TestScanNotFinishedReason`、备份运行 `TestBackupBatch*`、补完 `TestResumeBackup*`、重试一轮 `TestStartRetryRoundStopsWhenTheFailuresFileCannotBeLookedAt`（`batch_backup_test.go`）；命令行 `TestCommandLineChecksTheMappingForASingleBucketBackup`、`TestCommandLineNamesTheBucketWithoutABackupBucket`、`TestCommandLineAcceptsBackupDirWithoutBkt`、`TestCommandLineBacksUpOnlyBktWithBackupDir`、`TestCommandLineRefusesBackupDirNextToAnotherInput`、`TestCommandLineNeedsBackupOutputDirForBackupDir`、`TestCommandLineResumeDirFinishesABackupRun`（`command_line_test.go`）；真实进程 `TestBatchBackupRunSurvivesKillAndResumesToEnd`（`batch_backup_kill_test.go`，见 §7.8）。

33. **备份带上对象的元数据**（2026-12-24 起；设计 `docs/superpowers/specs/2026-12-24-backup-object-metadata-design.md`；代码 `object_meta.go`、`s3client.go`、`backup.go`、`backup_verify.go`）：备份对象除了字节，还带着源对象的八项内容信息、标签和访问权限。例子：源对象 `photos/2026/a.jpg` 的内容类型是 `image/jpeg`、有一项自定义元数据 `x-amz-meta-batch: 20261220`、两个标签 `env=prod` 和 `owner=team-a`、访问权限是「主人拥有全部权限」——备份出来的同名对象这四样都在。
  - **带什么、不带什么**：八项内容信息是内容类型、缓存策略、下载时的文件名、内容编码、语言、缓存过期时间、自定义元数据（`x-amz-meta-*`）、网页跳转地址；标签在上传请求里用 `x-amz-tagging` 带上；访问权限（ACL，一张写明哪个账户或哪类用户能对这个对象做什么的名单）在上传之后用 PutObjectAcl 写。存储类型、对象锁、加密设置不带，备份对象用备份桶的默认设置（设计第 2 节）。源对象的 `Content-Encoding` 里带 `aws-chunked` 这一项时，这一项不带到备份对象上（`uploadMeta` 丢掉它）：例，源对象是 `gzip,aws-chunked`，备份对象是 `gzip`；源对象只有 `aws-chunked`，备份对象就不带 `Content-Encoding` 这个头。不带 `aws-chunked` 的值原样带上，词之间的空格也保留（2026-12-25 修：此前每个词都被去掉两端的空白再拼回去，`zstd, identity, gzip` 变成 `zstd,identity,gzip`）。这个值说明当初那个请求是怎么发的，不是内容的编码方式，而备份上传发的是原始字节。
  - **流程**（`BackupChecker.Handle` → `backup`，设计第 5 节）：HEAD 源对象（`ObjectHead`）→ ETag 门（和行里的不一样记 `mismatch.txt`，到此为止）→ 读标签（`head.TagCount` 非 nil 才读：HEAD 报了 `x-amz-tagging-count` 才读，`0` 也读一次，读到空集合就不带 `x-amz-tagging`；应答里没有这个头就不读）→ 读访问权限（`GetObjectACL`，留下应答正文的原始字节）→ 中转（上传请求带八项内容信息和标签，不带访问权限；多段对象写在创建分段上传的请求里）→ ETag 终验（不一样记 `backup_failed.txt`，stage=etag，不写访问权限）→ 写访问权限（`PutObjectACL` 往备份对象写那份原始字节）→ 读回核对（`verify_backup_metadata` 开时，见下面「读回核对」一条）→ 记 `backup_ok.txt`。每个对象多两到三次不传数据的请求，开了读回核对再多两到三次。
  - **`ObjectHead` 装的是 SDK 解析后的应答**：自定义元数据的名字被 SDK 转成小写，各项的值被 SDK 去掉两端的空白（`aws-sdk-go-v2` v1.114.10 的 `deserializers.go`，`awsRestxml_deserializeOpHttpBindingsHeadObjectOutput`）；`Expires` 取 `ExpiresString`：值和别的项一样被 SDK 去掉两端的空白，「原始」只指它不被改写成日期格式（不要求是 HTTP 日期）；上传时由 `withRawExpires` 在签名前写进请求头。访问权限不走 SDK 的解析结果：`withRawResponseBody` 把应答正文原样留下；应答是 2xx 但 SDK 自己的解析器不认时，这是一个带着 2xx 状态码的错误，正文不返回。
  - **两个 per-call 中间件**（`s3client.go`，都加在 `middleware.After`，也就是所在步骤的最里层）：读——`withRawResponseBody` 加在 Deserialize 步骤，`next.HandleDeserialize` 返回之后把应答正文读进内存，再换回去让 SDK 的解析器照常解析，字节留在闭包里；写——`withRawRequestBody` 加在 Serialize 步骤，用 `SetStream` 把请求正文换成给定的字节（包一层带 `Close` 的 `*bytes.Reader`），`Content-Type` 设成 `application/xml`，`AccessControlPolicy` 只给一个非 nil 的占位值让 SDK 序列化出正文。SDK 之后的步骤照常算长度、校验值和签名。这依赖 SDK 内部的步骤顺序，SDK 升级时要重新验证。
  - **上传请求不带的东西**：不带访问权限（`x-amz-acl`、`x-amz-grant-*`）、`x-amz-checksum-*`、`x-amz-trailer`；`x-amz-content-sha256` 仍是 `UNSIGNED-PAYLOAD`（不变量 21 不变）。不带 `x-amz-checksum-*` 是因为客户端用 `s3.New` 构造时没有设置 `RequestChecksumCalculation`（保持零值）：SDK 不会给 PutObject 和 UploadPart 加校验和头，只有要求校验和的 PutObjectAcl 带 `x-amz-checksum-crc32`；不要把它设成 `WhenSupported`，那会让中转上传在纯 HTTP 下失败、在 HTTPS 下发出 aws-chunked 分帧（见不变量 21）。上传请求的 `Content-Encoding` 永远不带 `aws-chunked` 这一项：工具自己不加，源对象的值里有这一项时 `uploadMeta` 也把它丢掉（见上面「带什么、不带什么」）。
  - **六个内容头可以不参与签名**（2026-12-29 起；设计 `docs/superpowers/specs/2026-12-29-unsigned-content-headers-design.md`）：私有存储（Java + C 底层）验签时把签名头的值做 ISO-8859-1 → UTF-8 转码（连续空格照标准 SigV4 折成一个，不去空格），和 aws-sdk-go-v2 算的签名对不上；值里有非 ASCII 字节时才会这样。`Content-Disposition`、`x-amz-meta-*`、`x-amz-website-redirect-location` 这三个头存储能正常处理特殊字符，其余的签名头不能（用户 2026-12-29 告知；`Expires` 用一次 403 应答的 `StringToSign` 核对过，其余按用户的描述）。备份流程因此被拒：源对象的 `Expires` 是 `说明`，存储在 HEAD 里返回非法 UTF-8（`e8 20 20 20 20 e6 98 8e`），工具原样发回去，记 `stage=upload`。配置项 `sigv4_sign_content_headers` 默认 `true`（和现在一样全签）；写 `false` 时 `PutObjectStream` 和 `CreateMultipart` 不把这六项（`Content-Type`、`Cache-Control`、`Content-Disposition`、`Content-Encoding`、`Content-Language`、`Expires`）放进 SDK 的输入结构，改挂 per-call option `withUnsignedContentHeaders`：Serialize 步骤末尾删掉 SDK 给流式请求体补的默认 `Content-Type: application/octet-stream`，Finalize 步骤里 `Signing` 之后把源对象有值的头写上去（空的不写）。请求头上实际发的值不变；不重算签名、不解析 `Authorization`。只作用于这两个上传请求，其它请求一个字节不变。仍然签的头：`host`、`content-length`、所有 `x-amz-*`，以及 SDK 自己加的 `accept-encoding`、`amz-sdk-invocation-id`、`amz-sdk-request`（值都是 ASCII）。源对象没有 `Content-Type` 时请求上就没有这个头（今天带的是 SDK 的默认值）。没验证的：私有存储是否接受「头在请求上、但不在 SignedHeaders 里」、不签名的头是否照样保存（存储上试的时候对象要带 `Content-Type`：AWS 文档对 `Content-Type` 是否必须进签名有两句互相矛盾的话，见设计文档 §6）；源对象没有 `Content-Type` 时备份对象上存储给的默认值是什么；存储对那三个头以外的签名头是否都转码（只核对过 `Expires`）。不签名的头在传输途中被改不会导致验签失败；中转上传的字节本来就不靠签名保护（`UNSIGNED-PAYLOAD`，靠 ETag 终验），这六项靠写完之后的读回核对。依赖 SDK 内部的步骤顺序（`Serialize` 末尾在签名之前、`Signing` 之后是传输之前），SDK 升级时要重新验证；SDK 每次尝试先克隆请求再跑签名之后的步骤，所以后加的头在每次尝试上都有。回归钉：`TestS3ClientUploadLeavesTheContentHeadersOutOfTheSignature`、`TestS3ClientUploadSignsTheContentHeadersWhenTheSwitchIsOn`、`TestS3ClientUploadWithoutContentHeadersSendsNoContentTypeWhenNotSigning`、`TestS3ClientUploadSurvivesAStorageThatManglesSignedHeaderValues`、`TestS3ClientSignedContentHeadersTheStorageHandles`、`TestS3ClientUploadWithoutSignedContentHeadersKeepsThemOnEveryAttempt`、`TestS3ClientUnsignedContentHeadersLeaveOtherRequestsAlone`、`TestS3ClientUnsignedContentHeadersAndSpaceCollapsing`（`s3client_content_headers_test.go`）；`TestRunBackupFileLeavesTheContentHeadersOutOfTheSignature`（`main_backup_test.go`）；`TestLoadConfig_SigV4SignContentHeaders`、`TestPrintConfigNamesTheSigV4SignContentHeadersSwitch`（`config_test.go`）。
  - **标签的编码**：`encodeTagging` 把每个标签的名字和值分别做 `url.QueryEscape`，用 `=` 连接，多对之间用 `&`，顺序照读到的顺序，不排序；空的名字或空的值编码成 `=值` 或 `名字=`，不丢。空格写成 `%20`，不写成 `+`：`url.QueryEscape` 把空格写成 `+`，工具（`tagField`）把它改成 `%20`；名字或值里本来就有的加号已经是 `%2B`，不受影响。私有存储上实测过的是「空格写成 `%20`」和「加号写成 `%2B`」这两种形式，空格写成 `+` 没有测过。
  - **四个新的 `stage`**（`backup_failed.log`；`backup_failed.txt` 的行格式不变，失败行照常可自喂重试）：`tags`（读源对象的标签出错）、`acl`（读源对象的访问权限出错，或者应答正文是空的——空正文不发 PutObjectAcl）、`acl_write`（往备份对象写访问权限出错）、`verify`（读回核对发现备份对象和上传时带过去的不一样，或者读备份对象出错，见下面「读回核对」一条）。前两个在上传之前：读不了的对象不上传，备份桶里不留只备份了一半的对象。`acl_write` 时字节已经上传，备份对象留在备份桶里，访问权限是默认值；这一行重试时会重新上传、重新写访问权限。进程在上传之后、写访问权限之前被杀时，备份桶里同样留下一个访问权限是默认值的对象，这一行没有结果行；续跑会把这一行再备份一遍并写上访问权限（`TestBackupRunKilledBeforeTheACLIsWrittenResumesAndWritesIt`）。
  - **读回核对**（2026-12-25 起；设计 `docs/superpowers/specs/2026-12-25-backup-verify-design.md`；代码 `backup_verify.go`）：写完访问权限之后、记 `backup_ok.txt` 之前，用 worker 的第二个客户端（`backupS3`，绑在备份桶上，同一个节点、同一个在途上报）把备份对象读回来比：HEAD 一次；源对象的 HEAD 报了标签个数时 `GET ?tagging` 一次；`GET ?acl` 一次。八项内容信息里上传时非空的七项，备份对象上必须有相同的值（上传时为空的项不比，存储给备份对象补的默认值不算错）；内容编码和上传时的值比，也就是去掉了 `aws-chunked` 之后的那一份；自定义元数据整张表必须相同。标签按「名字到值」比，不看顺序。访问权限先比原始字节，不同再比 SDK 解析出来的两份结构：Owner 的 ID、每一条授权（被授权者的类型、ID、URI、邮箱，权限），不看顺序；显示名不比，它由存储填充；任何一边解析不出来时按对不上处理；备份对象的应答正文是空的也算对不上。**对不上**：记 `backup_failed.txt`，`backup_failed.log` 的 `stage=verify`，错误里写明哪一项、两边的值；备份对象留在备份桶里；算「节点应答过」（不是节点故障）。**读备份对象的请求失败**：同样记 `stage=verify`，按请求错误判节点（没有应答或 5xx 算节点故障，4xx 不算）。配置开关 `verify_backup_metadata` 默认开，关掉时这三次读都不发。回归钉：`TestVerifyContentHeadersComparesOnlyWhatWasUploaded`、`TestVerifyUserMetadataNeedsTheSameMap`、`TestVerifyTagsIgnoresOrder`、`TestVerifyACLAcceptsEqualBytesOrEqualStructure`（`backup_verify_test.go`）；`TestBackupCheckerVerifiesTheBackupObject`、`TestBackupCheckerVerifyFindsADifferentContentHeader`、`TestBackupCheckerVerifyFindsDifferentTags`、`TestBackupCheckerVerifyFindsDifferentAccessPermissions`、`TestBackupCheckerVerifyReadFailureFailsTheRow`、`TestBackupCheckerWithoutVerifyReadsNothing`（`backup_test.go`）；`TestRunBackupFileVerifiesTheBackupObject`（`main_backup_test.go`）。
  - **不新增汇总数字和结果文件**：配置项只多了一个 `verify_backup_metadata`（默认开）；`backup_ok.txt`、`backup_failed.txt`、`mismatch.txt` 的行格式不变。`-check-file` 不受影响：它也调用 `HeadObject`，只跟着改调用处，行为不变。
  - **慢速模式与在途上报**：三个新请求和读回核对的三个读和别的请求一样判（不变量 10）——没有应答或 5xx 算节点失败，4xx 不算；访问权限的应答正文是空的不是请求出错，算 `nodeAnswered`；2xx 但 SDK 解析器不认的应答带着 2xx 状态码，也算 `nodeAnswered`。这六个请求都在 `tracedAPI` 里逐个列出，`inflight` 行能点名它们（不变量 28）；读回核对发现不一样不是请求出错，算 `nodeAnswered`。
  - **使用上要知道的**：别的账户当主人的对象会在某一步进 `backup_failed.txt`——实测到的是「名单属于别的账户时，私有存储拒绝把它写进备份对象的访问权限」（设计第 10 节 3b：400 `InvalidArgument`，`Invalid id`；设计第 9 节）。读不到源对象的访问权限时是 `stage=acl`（不备份字节），读得到、但名单写不进备份对象时是 `stage=acl_write`（字节已经上传）。**没有测过**的两种情况：备份账户不是主人、却同时有读和读访问权限的授权（设计第 12 节第 2 条）；名单的主人是备份账户自己、只有被授权者里有别的账户的编号（设计第 12 节第 3 条）——后一种决定「备份账户自己是主人的对象能不能完整备份」，所以文档里不写这句结论。覆盖上传会把对象的访问权限重置成默认值（private），所以每次备份（包括重试和续跑）都要重新写访问权限；自定义元数据的值含非 ASCII 字符时私有存储读回来的是双重编码的值，工具原样写回，写回后读回是否相同没有测过（设计第 12 节第 1 条）。读回核对第一次在私有存储上跑，可能有一批行落到 `stage=verify`：就是这一种。访问权限这一项在私有存储上测过（2026-12-24 测试 2e：读一个对象的名单、原样写给同一账户的另一个对象，读回逐字节相同）；没跑过的是字节不同时走的结构比较，以及多段对象在 Complete 之后写访问权限（早先的记录说有效，这次没有单列）。本地 minio 的 HEAD 不返回网页跳转地址、写访问权限不生效，所以真实端点测试只用 minio 能原样存下的元数据。
  - **回归钉**：`TestEncodeTagging`、`TestUploadMeta`（`object_meta_test.go`）；`TestS3ClientHeadObjectReturnsTheContentHeaders`、`TestS3ClientPutObjectStreamSendsTheContentHeadersAndTags`、`TestS3ClientCreateMultipartSendsTheContentHeadersAndTags`、`TestS3ClientGetObjectTaggingReturnsTheTagsInOrder`、`TestS3ClientGetObjectACLReturnsTheAnswerBytes`、`TestS3ClientGetObjectACLRejectedByTheParserKeepsTheStatus`、`TestS3ClientPutObjectACLSendsTheGivenBytes`、`TestS3ClientUploadWithoutMetadataSendsWhatItSentBefore`（`s3client_test.go`）；`TestBackupCheckerCarriesTheMetadataOntoTheBackupObject`、`TestBackupCheckerMultipartCarriesTheMetadataAndWritesTheACLAfterComplete`、`TestBackupCheckerDoesNotReadTagsWithoutATagCount`、`TestBackupCheckerReadsTagsWhenTheCountIsZero`、`TestBackupCheckerTaggingFailureFailsBeforeAnyUpload`、`TestBackupCheckerACLFailureFailsBeforeAnyUpload`、`TestBackupCheckerEmptyACLBodyFailsBeforeAnyUpload`、`TestBackupCheckerPutACLFailureFailsTheRow`、`TestBackupCheckerETagMismatchWritesNoACL`（`backup_test.go`）；`TestRunBackupFileWritesTheSourceACLOntoTheBackupObject`（`main_backup_test.go`）；`TestBackupRunKilledBeforeTheACLIsWrittenResumesAndWritesIt`（`backup_resume_kill_test.go`）；慢速模式 `TestBackupCheckerHandleReturnsOnlyTheErrorThatPutsTheWorkerInSlowMode`（`slowmode_test.go`，多了三个新请求各三种应答——没有应答、5xx、4xx——的九个子用例）；在途上报 `TestS3ClientReportsEveryKindOfRequestOpenToTheWorkersSlot`（`s3client_v1_test.go`，12 种请求各一个子测试）。

## 5. CLI 与配置

### CLI flags
```
-c <path>          # 配置文件，必填
-bkt <bucket>      # 桶名，可选：只处理这一个桶（它须在 accounts 里）；不给就处理配置里的所有桶。下面六个单桶参数必须和它一起用
-prefix <prefix>   # 列举前缀，可选，默认空
-list-file <path> # 断点续跑文件，可选；读 list_failed.txt 格式 `prefix\x1f<marker>` 把 (prefix, marker) seed 进 BFS（与其他文件 flag 互斥）
-check-file <path> # 重查文件，可选；mixed 格式（`bkt\x1fkey\x1f<etag>` / `bkt\x1fkey\x1f<md5>-<partcnt>\x1foff...`），check_failed/mp_check_failed/mismatch 的统一重试入口（与其他文件 flag 互斥，需 is_check=true）；运行时在结果目录里留下 `check_list.txt` 和 `check_checkpoint.txt`，被杀后用 `-resume-check` 续跑（不变量 30）
-backup-file <path> # 备份列表文件，可选；HEAD 之后先比 ETag+读标签和访问权限+中转+ETag 终验+写访问权限，不探测损坏；备份对象带上源对象的元数据（见不变量 33）（与其他文件 flag 互斥，需配置 backup_output_dir，且 -bkt 的桶在 backup_buckets 里有备份桶）
-backup-dir <dir>  # 开始一次备份运行，可选；一次扫描运行的输出目录：把每个桶的损坏对象行合并成清单后逐个桶备份，写进各自的备份桶（backup_buckets），可以和 -bkt 一起用只备份这一个桶（与其他文件 flag 互斥，不能和 -prefix 一起用，需配置 backup_output_dir；不变量 32）
-resume-list <dir> # 续跑被 kill -9 的扫描，可选；上一轮扫描运行的结果目录，工具读其中的 list_checkpoint.txt：把那一轮没做完的每个目录重新 seed 进队列（在途的从它们的游标续列，其余的从头列）；与其他文件 flag 互斥，-prefix 必须为空（journal 即扫描范围）
-resume-dir <dir>  # 补完一次扫描运行或备份运行，可选；那次运行的输出目录（扫描运行：不带上面参数启动的运行，或之前用本参数补过的运行；备份运行：用 -backup-dir 启动的运行，或之前用本参数补过的运行；按 run.log 的内容分辨）。每个没做完的桶接着做、重试失败的部分，扫描运行里还会从头扫，结果写回这个目录；可以和 -bkt 一起用只补一个桶。与其他指定文件或目录的参数互斥，不能和 -prefix 一起用（不变量 31、32）
-resume-check <dir> # 续跑被 kill -9 的 check-file 运行，可选；上一轮 -check-file 或 -resume-check 运行的结果目录（output_dir）：把它清单里 checkpoint 之后的行当作本轮的清单接着查（与其他文件 flag 互斥，需 is_check=true）
-resume-backup <dir> # 续跑被中断的备份，可选；上一轮 -backup-file 或 -resume-backup 运行的结果目录：从那一轮 checkpoint 之后的那一行接着备份（与其他文件 flag 互斥，需配置 backup_output_dir，且 -bkt 的桶在 backup_buckets 里有备份桶；不经过 run()，见不变量 29）
```

### config.yaml 字段
| 字段 | 默认 | 说明 |
|---|---|---|
| `endpoints` | 必填 | ip:port 列表，至少 1 个 |
| `scheme` | `http` | `http` 或 `https`（后者跳过证书校验）。只接受这两个词，区分大小写；其他值（`HTTPS`、`ftp`、`http://` 等）启动报错 |
| `accounts` | 必填 | 账户列表，每项 `ak`、`sk`（SigV4 静态凭证）和 `buckets`；写法和 delete_marker_list_tool 相同。处理一个桶时用它所属账户的密钥。启动时检查：至少一项；每项的 `ak`、`sk`、`buckets` 都填了；桶名能当目录名；同一个桶名只出现一次。最外层的 `ak`、`sk` 已经去掉（不变量 31） |
| `list_concurrency` | `8` | 列举并发度 |
| `check_concurrency` | `16` | 校验并发度 |
| `output_dir` | `.` | 输出目录 |
| `output_dir_timestamp` | `true` | true=目录名追加 `<YYYYMMDD_HHMMSS>` 后缀（`./out` → `./out_20260908_175201`）隔离每次运行；false=固定使用 output_dir 原样路径（只有想让各次执行的结果留在同一个固定目录里时才设 false；`-resume-dir`、`-resume-check`、`-resume-backup` 在 true 下照常续跑，其中 `-resume-check`、`-resume-backup` 每一轮的结果写进一个新的带时间戳的目录）。后缀在 `LoadConfig` 内追加（尾部 `/` 先裁剪），下游全部用改写后的 `cfg.OutputDir`；同一 `stamp` 同时作用于 `backup_output_dir` |
| `backup_output_dir` | （无，必填） | 备份的输出目录（`-backup-file`、`-resume-backup`，以及备份运行 `-backup-dir`）；与 `output_dir` 分离以免 backup 结果与 list/check 结果混写。`NewBackupOutput` 用 `cfg.BackupOutputDir` 建 `MkdirAll` 并写所有 backup 文件；list/check 模式忽略该字段。`main` 启动时若给了 `-backup-file`、`-backup-dir`、`-resume-backup` 之一而 `BackupOutputDir==""` 直接 `os.Exit(2)`，同样受 `output_dir_timestamp` 控制并与 `output_dir` 共享同一时间戳成对生成。备份运行里它是运行目录，每个桶的文件在 `<运行目录>/<桶名>/` 下（不变量 32） |
| `backup_buckets` | 空 | 源桶名到备份桶名的映射（`ab: ab_backup`），备份时每个源桶的对象写进它自己的备份桶；`Config.BackupBucket` 不从文件读，`forBucket` 按正在处理的桶填入。备份开始前检查整份映射：`accounts` 里的两个桶不能映射到同一个备份桶，备份桶不能是 `accounts` 里的桶；值为空的条目、源桶不在 `accounts` 里的条目不检查（`checkBackupBuckets`）。`-bkt` 的桶在这里没有条目时，`-backup-file`、`-resume-backup` 报用法错误，备份运行里这个桶记 `not_backed_up`（不变量 32）。`backup_bucket` 这个键不再读 |
| `create_backup_bucket` | `false` | 备份开始前，备份桶不存在时是否自动创建。开启后每次备份开始之前先对每个要写入的备份桶发一次 HEAD，存储回答 404 才创建，用源桶所属账户的密钥，建桶请求不带区域信息；HEAD 或创建得到别的应答时整次备份停下，不写任何文件。详见不变量 32 |
| `verify_backup_metadata` | `true` | 备份一个对象时，写完访问权限之后是否把备份对象的八项内容信息、标签和访问权限读回来、和上传时带过去的值比（不变量 33）。默认开；写 `false` 关掉，这三次读都不发。`LoadConfig` 预设为 true，不经它直接构造的 `Config` 是零值（关） |
| `sigv4_collapse_spaces` | `true` | 签名时是否把请求头的值里连续的空格折成一个（标准 SigV4 和存储的默认都是折叠）。存储关着验签开关的节点上写 `false`：工具对带连续空格的值按不折叠重算签名，只改签名，请求头上的值不变（不变量 21）。`LoadConfig` 预设为 true；不折叠的规则只在验签桩上验证过，私有存储上没有实测 |
| `sigv4_sign_content_headers` | `true` | 备份上传的六个标准内容头（`Content-Type`、`Cache-Control`、`Content-Disposition`、`Content-Encoding`、`Content-Language`、`Expires`）是否参与签名。写 `false` 时它们照旧发到请求上，只是不进 SignedHeaders；`content-length` 和 `x-amz-*` 照旧签（不变量 33）。`LoadConfig` 预设为 true，不经它直接构造的 `Config` 是零值（不签） |
| `is_check` | `true` | true=列举+校验；false=仅列举（不校验普通对象，不写对象文件，不创建 owner 目录，仅写 list_failed.*） |
| `is_success_log` | `false` | 主扫描是否记录正常普通对象到 `<ownerID>/ok_objects.txt`。`-check-file` 模式恒记录，不受此项控制 |
| `max_keys` | `1000` | 每次 LIST 请求的最大键数。不配时默认 1000（S3 单页上限）；配了就必须在 1..1000 内，否则启动报错。决定分页粒度；服务端单页响应上限。`checkShortResponse` 用它判定短响应 quirk（IsTruncated && entries<max_keys）。无 LoadConfig 的直接 Config（maxKeys<=0）禁用短响应检测 |
| `encoding_type_url` | `false` | true 时 LIST 请求带 `EncodingType=url`。wire 上 server 字段（key/prefix/marker）URL 编码，保护 XML 反序列化免受 `\x1f` 等 XML 1.0 非法控制字符撕裂。出口由 `wireDecoder` 统一 `QueryUnescape` 解码（边界 A，见不变量 22）。Wire decode 失败保留原值 best-effort，warn 一次/页到 `list_failed.log`。**在目标服务器上启用前必须先探测**——某些 S3 实现不支持该参数或解码行为不同（见 `memory/encoding-type-marker-semantics.md`） |
| `debug_log` | `false` | true 时每次 LIST 请求打三行 Debug 级诊断（`list-page req`/`list-page err`/`list-page resp`）到 run.log，记录 marker/delim/maxKeys/req_id/next/truncated/nContents/nCP。便于追 marker 游标漂移与短响应 quirk。nil 守卫——无 logger 时不打。详见不变量 26 |
| `latency_window_sec` | `60` | 进度行上耗时字段的周期长度（秒）。LIST 的 `list_avg_ms`/`list_max_ms` 和 GET 的 `get_avg_ms`/`get_max_ms` 都只统计这么长时间内返回的请求，每过一个周期清零重算，反映**当前批次**的情况（从运行开始累计的平均值会被早期 spike 稀释、掩盖当前批次问题，所以不记录）。0=用默认 60s；负值启动报错。详见不变量 25 |
| `multipart_check_mode` | `0` | 多段对象损坏检查模式：`0`=关闭（全部写 mp.txt 不检查）；`1`=offset 检查（LIST 带 `internal-list-mp-offset: true` header，多段 ETag 返回 `<md5>-<partcnt>-<off0>|<off1>|...`——服务端 ETag 内部分隔符仍是 `|`，由服务端生成不可改，按真实 part 边界逐段检查；解析不出 offsets 回落 list_parse_failed.txt，**不再**写 mp.txt）。非法值启动报错 |
| `whole_object_probe_threshold` | `1024` | 小对象全读阈值（字节）。`0<Size<=该值` 时走快路径：单次 `RangeGetAt(0, thr)` 读全对象：开头命中 `chunkSigRe`（`;chunk-signature=` 强特征）即损坏，或以 chunk 长度行开头且命中 `trailerRe`（`0\r\nx-amz-checksum-<algo>:<value>\r\n\r\n`，值后面可以有一个 `\n`，标记后面只可能再有 `\r\n`）才损坏，1 请求覆盖段首+段尾两种损坏；超过该值走多探测：普通对象先读 head@0，head 以 chunk 长度行 `<hexlen>\r\n` 开头才再读 tail@Size-128（否则 1 请求即判干净）；多段每个 part offset 一次探测（无 tail probe）。`0` 与不配相同取默认 1024。负值启动报错 |
| `chunk_sig_regex` | （内置） | 段首签名头的正则，Go regexp 语法。不写或写空串用内置值 `^[0-9a-fA-F]{1,10};chunk-signature=[0-9a-fA-F*]{32,256}\r\n`（签名 32 到 256 个十六进制字符或 `*`：SigV4 是 64 位，SigV4a 在 .NET 里补齐到 144 位）；编译不过启动报错。原样使用，不自动补 `^`。详见不变量 16 |
| `trailer_regex` | （内置） | 对象尾 trailer 标记的正则（只对单次 PUT 生效）。不写或写空串用内置值 `0\r\nx-amz-checksum-[a-z0-9]+:[^\r\n]*\n?(?:\r\n){2,}$`；编译不过启动报错。原样使用，不自动补结尾锚。详见不变量 16 |
| `chunk_size_line_regex` | （内置） | chunk 长度行的正则，本身不算判据，只作 `trailer_regex` 的前提。不写或写空串用内置值 `^[0-9a-fA-F]+\r\n`；编译不过启动报错。原样使用。详见不变量 16 |
| `is_multipart_success_log` | `false` | 主扫描是否记录干净的多段对象到 `<ownerID>/ok_mp.txt`。`-check-file` 模式恒记录，不受此项控制 |
| `failure_threshold` | `3` | 同一个 worker 连续失败多少次进入慢速模式：达到后每做下一项之前先等 `slow_mode_interval_sec` 秒，成功一次恢复正常速度。只有节点出故障才算失败：请求没有拿到应答（超时、连接不上）或应答是 5xx；4xx 不算（404 对象不在了、403 没有权限等，照常写失败文件）——节点在应答，和成功一样清零计数；不发请求就落定的对象（空对象、没有 offsets 的多段对象）既不算失败、也不结束慢速模式，上一项是这类对象时下一项之前也不等。不配或 0 用默认 3，负值启动报错。详见不变量 10 |
| `slow_mode_interval_sec` | `60` | 慢速模式下两次请求之间至少隔多少秒（上一项没有发请求时，下一项之前不等）。浮点秒；不配或 0 用默认 60，负值 / NaN / 无穷大启动报错。详见不变量 10 |
| `dial_timeout` | `10` | 单次 TCP 建连超时（秒）。建连阶段（SYN→SYN-ACK→ACK）上限。endpoint 写的是域名时，域名解析也算在这一次建连里（Go 的 `net.Dialer.Timeout` 同时约束两者），解析慢的域名要把它调大。黑洞 IP（不路由、不回 RST）OS 默认 SYN 重试 ~75s（macOS）/ ~127s（Linux），默认 10s 兜底；`0` 与不配相同取默认 10。负值启动报错。只控制建连阶段，不影响已建立连接上的请求/响应传输。所有 s3 client 构造（`newWorker`、preflight）共用；TLS 握手另有固定的 10 秒上限（不可配置，`https` 时才用到） |
| `response_header_timeout` | `30` | 等服务端响应头超时（秒）：请求发出后等服务端响应头（status line + headers）的上限，不含响应体传输。所有请求共用它，LIST、HEAD、GET 在代码里都没有别的超时。不配是 30；**写 0 表示不限时**；负值启动报错。注意 SDK 对同一次请求会自己先尝试 3 次、每次到这个时间被切断，所以节点不应答时一次请求要到约 3 倍这个时间之后才报错，报错原样返回给调用方（默认 30，约 90 秒）。2026-12-02 之前默认是 0，HEAD 和 GET 另有代码里写死的 30 秒。 |
| `list_checkpoint_interval_sec` | `1800` | journal 快照间隔（秒）。扫描每隔该值把扫描进度写一次 `list_checkpoint.txt`，被 kill -9 后最多重做一个间隔的进度（不变量 20）。每份快照把所有未完成的目录整体重写一遍并 fsync。间隔越小，被杀后重做越少，写盘越多。负值启动报错。烟囱测试要缩短间隔，直接在 cfg 里改这一项（§7.4） |
| `check_checkpoint_interval_sec` | `60` | check-file 模式（`-check-file`、`-resume-check`）写 checkpoint 的间隔（秒），规则同 `backup_checkpoint_interval_sec`：每隔这么久，先把结果文件刷盘并 fsync，再把行号记进结果目录（`output_dir`）的 `check_checkpoint.txt`；check-file 运行被 kill -9 后 `-resume-check` 从这个行号之后接着查，最多重做一个间隔里处理的行（不变量 30）。0 与不配相同取默认 60，负值启动报错 |
| `backup_checkpoint_interval_sec` | `60` | 备份模式写 checkpoint 的间隔（秒）。每隔这么久，先把结果文件刷盘并 fsync，再把「清单里这个行号之前的行都已处理完」记进结果目录的 `backup_checkpoint.txt`；备份被 kill -9 后 `-resume-backup` 从这个行号之后接着备份，最多重做一个间隔里处理的行（不变量 29）。每次只刷几个结果文件，所以间隔可以比 journal 短得多。0 与不配相同取默认 60，负值启动报错 |
| `progress_interval_sec` | `10` | 进度行间隔（秒）。独立的 ticker 每隔这么久打一行，与 worker 数量、处理速度无关。浮点数（测试用毫秒级间隔）；0 与不配相同取默认 10，负值、NaN、无穷大启动报错。2026-12-02 之前叫 `progress_interval`（每个 worker 每处理多少个对象打一行，默认 5000）；旧配置里的那个键现在被忽略。详见不变量 28 |
| `inflight_threshold_sec` | `10` | 一个请求发出多少秒还没返回，就在进度行后面点名它的 worker（`inflight` 行）。浮点数（测试用毫秒级）；0 与不配相同取默认 10，负值、NaN、无穷大启动报错。正常的请求只要几毫秒，所以被点名基本就是节点不应答；backup 模式里大个的普通对象是中转成一个 PUT 请求的，传多久点名多久，属正常。详见不变量 28 |
| `obj_ch_capacity` | `max(check_concurrency*4, 2000)` | lister→checker channel 容量；`0` 走默认 |
| `output_ch_capacity` | `1024` | output writer channel 容量（每个结果/处理文件一个 channel）；`0` 走默认 |

## 6. 输出文件（append 模式）

**扫描运行（多个桶）时多一层目录**（不变量 31）：运行目录（`output_dir` 加时间戳）里只有 `run.log`（这次运行的记录）、`prefix.txt`（这次运行用的前缀）和 `ownerIds.txt`（这次执行处理的桶下面出现过的全部 owner 的目录名，去重、排序后一行一个；每次执行整体重写，不追加；见不变量 31），下面这些文件都在每个桶的子目录 `<运行目录>/<桶名>/` 里，和单桶扫描时相同。**备份运行（`-backup-dir`）也多一层目录**（不变量 32）：运行目录（`backup_output_dir` 加时间戳）里只有 `run.log`、`scan_dir.txt`（这次备份读的扫描目录的绝对路径，只记输入在哪里）和每个桶的子目录 `<运行目录>/<桶名>/`；下表里写「`-backup-file`」的 `backup_*` 各行和 `parse_failed.txt` 都在桶的子目录里，和单桶的 `-backup-file` 相同。带六个单桶参数运行时，这些文件直接在 `output_dir` 下。

所有 `.txt` 结果/处理文件走 channel(1024) → bufio(64KB) → fd 的 writer goroutine；除 64KB 攒满与 Close 时 Flush 外，每 `outputFlushInterval`（3s，`output.go`）周期 Flush 一次——kill -9 的每文件损失上界从 64KB 缓冲压到 ≤3s 的行（失败文件即补跑输入，不能整段蒸发）。`.log` 文件走 slog 逐条直写（每条一次 write()），天然无此窗口。`list_checkpoint.txt` 和 `list_checkpoint.txt.tmp` 两个例外不走这条管线：由快照直接写临时文件、fsync 后改名覆盖（不变量 20）。备份模式的 `backup_list.txt` 和 `backup_checkpoint.txt` 也不走这条管线（不变量 29）；check-file 模式的 `check_list.txt` 和 `check_checkpoint.txt` 同样不走（不变量 30）。

### 结果文件（按 OwnerID 分目录，`<output_dir>/<ownerID>/<filename>`；OwnerID 为空 → `_unknown/`）

| 文件 | 内容 | 何时写 |
|---|---|---|
| `corrupted_objects.txt` | 损坏普通对象：key + ETag（`bucket\x1f<escaped-key>\x1f<md5>`） | Range GET 命中 chunk-signature/trailer（`is_check=true`） |
| `mp.txt` | 多段对象：key + ETag（`bucket\x1f<escaped-key>\x1f<md5>-<partcnt>`，没有 offsets） | `multipart_check_mode=0` 时所有多段对象；`-check-file` 时两种行也在这里，都不认干净：HEAD 的 ETag 和行里不一样的（对象被改写过，行里的 offsets 不再属于它）；HEAD 的 ETag 一样、但行里的 offsets 有一个在对象大小之外或等于大小的（2026-12-01 起核对，见不变量 17；行里的 offsets 是错的，此前会按放得进的 offsets 探测，可能把损坏的对象判干净）。`mode=offset` 的 ETag 解析失败**不**写 mp.txt（改写 list_parse_failed.txt） |
| `corrupted_mp.txt` | 损坏多段对象：key + ETag + offsets | `multipart_check_mode=1` 或文件检查模式（-check-file）分段检查命中。行是 `bkt\x1fkey\x1f<md5>-<partcnt>\x1foff0\x1foff1\x1f...`（对象的 ETag，再是真实 part 边界；可直喂 -backup-file/-check-file） |
| `ok_mp.txt` | 干净多段对象 key | 主扫描：`multipart_check_mode=1` 且 `is_multipart_success_log=true`；`-check-file`：恒写。行格式同 `corrupted_mp.txt`：`bkt\x1fkey\x1f<md5>-<partcnt>\x1foff0\x1f...` |
| `ok_objects.txt` | 正常普通对象：key + ETag（`bucket\x1f<escaped-key>\x1f<md5>`） | `is_success_log=true`；`-check-file` 模式恒写 |

### 处理文件（全局，根目录 `<output_dir>/<filename>`）

| 文件 | 内容 | 何时写 |
|---|---|---|
| `list_failed.txt` | 列举失败 `prefix\x1f<marker>`（marker 为失败那一页的 marker，即上一页的 `NextMarker`，第一页失败时为单字段 prefix；未配 `-prefix` 时根 prefix 失败写空行，合法条目） | list worker 调用失败（list-only 模式也写）；可直喂 `-list-file` 补跑（空行 = 根 prefix） |
| `list_failed.log` | 列举失败结构化错误（slog text，req_id/prefix/http_code/s3_code/err） | 同上 |
| `list_parse_failed.txt` | mode=offset 下 ETag 解析失败的 multipart 对象 `bucket\x1fkey\x1f<服务端返回的原始 ETag>` | **仅 mode=offset + S3 LIST**：服务端未实现 header / ETag 格式不符 / offset > Size。行的写法同 check_failed.txt，ETag 记原样；没有 offsets，直接喂 `-check-file` 会进 `parse_failed.txt`，要检查需人工补 part 边界。配套 `list_parse_failed.log`（slog，bucket/key/owner/size/etag_len/etag，完整 ETag 无截断） |
| `list_checkpoint.txt` | 扫描进度快照：`discovered\x1f<prefix>` / `cursor\x1f<prefix>\x1f<marker>` / `listed\x1f<prefix>\x1f<起始 marker>\x1f<结束 marker>`（覆盖式：每 `list_checkpoint_interval_sec` 秒（默认 1800）把所有未完成的目录整体重写一遍——先是队列里的目录，再是每个在途目录自己的那一行和它的 `listed` 行；每个目录自己的那一行通常只出现一次（例外见 §8.7），`listed` 是附加行；server 字段 `escapeServerField` 转义；没有 LIST 失败时，扫描正常结束留下的也是空文件） | 全新扫描、`-list-file` 轮、`-resume-list` 轮（`-check-file`、`-backup-file` 的运行不写）；恢复 = `-resume-list` 直喂（逐行读，不建全量表）；详见不变量 20 |
| `list_checkpoint.txt.tmp` | 正在写的快照：写完、fsync 之后改名覆盖 `list_checkpoint.txt`；只在写快照的时候存在 | 写快照时被 kill 会留下半个，不影响续跑（续跑只读 `list_checkpoint.txt`），下一次快照打开时截断重写 |
| `parse_failed.txt` | 输入解析失败的原始行（-list-file / -check-file / -backup-file 坏行、bkt 不匹配、whitespace-only 行、无效 `%XX` 转义） | `fileSource`/`readResumeList` 解析失败时写；不可自动补跑，需人工修输入 |
| `check_failed.txt` | 普通对象校验失败 `bkt\x1fkey\x1f<md5>\x1f<owner>` | checker 普通对象 RangeGet/HEAD 失败；可直喂 `-check-file`/`-backup-file` 普通对象输入补跑 |
| `check_failed.log` | 校验失败结构化错误（slog text，req_id/key/http_code/s3_code/err） | 同上 |
| `mp_check_failed.txt` | 多段分段检查失败 `bkt\x1fkey\x1f<md5>-<partcnt>\x1f<owner>\x1foff0\x1f...` | `multipart_check_mode=1`（或文件检查模式）时分段 RangeGet/HEAD 失败；可直喂 -check-file/-backup-file 补跑 |
| `mp_check_failed.log` | 多段分段检查失败结构化错误（slog text） | 同上 |
| `check_list.txt` | check-file 模式本轮的清单：`-check-file` 时是输入文件的副本，`-resume-check` 时是上一轮清单里没做完的行（根目录，即 `output_dir` 下） | 每一轮 check-file 运行开始时。先写成 `.tmp`、fsync，删掉目录里的 `check_checkpoint.txt`，再改名；见不变量 30 |
| `check_list.txt.tmp` | 正在写的新清单：写完并 fsync 之后，删掉 `check_checkpoint.txt`，再改名成 `check_list.txt`；只在换清单的时候存在 | 换清单时被 kill 会留下半份，不影响续跑（续跑只认 `check_list.txt`），下一次换清单时截断重写 |
| `check_checkpoint.txt` | check-file 模式的 checkpoint：一个行号 N，本轮清单的第 1 行到第 N 行都已处理完（成功、失败、`mp.txt`、坏行都算） | check-file 运行每隔 `check_checkpoint_interval_sec` 写一次，全部做完后再写最后一次；每次都先把结果文件刷盘。`-resume-check` 从第 N+1 行接着查；见不变量 30 |
| `check_checkpoint.txt.tmp` | 正在写的 checkpoint：写完就改名覆盖 `check_checkpoint.txt`；只在写 checkpoint 的时候存在 | 写 checkpoint 时被 kill 会留下半份，不影响续跑（续跑只读 `check_checkpoint.txt`），下一次写 checkpoint 时截断重写 |
| `backup_ok.txt` | 备份成功的原始输入行 | `-backup-file`：中转 + ETag 终验通过 + 访问权限写上了备份对象 |
| `backup_failed.txt` | 备份失败的原始输入行（可自喂重试） | `-backup-file`：HEAD 失败（stage=head）/读标签失败（stage=tags）/读访问权限失败或应答正文为空（stage=acl）/中转失败（stage=upload）/ETag 终验失败（stage=etag，坏副本保留）/写访问权限失败（stage=acl_write，备份对象留在备份桶里，访问权限是默认值）。`tags` 和 `acl` 在上传之前，这两种失败时备份桶里没有这个对象 |
| `backup_failed.log` | 备份失败结构化错误（stage：head→tags→acl→upload→etag→acl_write） | 同上 |
| `mismatch.txt` | HEAD 的 ETag 和行里不一样的原始行（对象在写这一行之后被改写过） | `-backup-file`：HEAD 的 ETag ≠ 行里的 ETag，类型不同只是其中一种；不中转；可直喂 `-check-file` 重查当前状态 |
| `backup_list.txt` | 本轮打算备份的清单：`-backup-file` 时是输入文件的副本，`-resume-backup` 时是上一轮清单里没做完的行；备份运行（`-backup-dir`）开始时是从扫描目录里合并出来的这个桶的损坏对象行，之后只在开始重试一轮时换成 `backup_failed.txt` 里的行 | 每一轮备份开始时（`backup_output_dir` 里；备份运行里在 `<运行目录>/<桶名>/` 里）。先写成 `.tmp`、fsync，删掉目录里的 `backup_checkpoint.txt`，再改名；见不变量 29、32 |
| `backup_list.txt.tmp` | 正在写的新清单：写完并 fsync 之后，删掉 `backup_checkpoint.txt`，再改名成 `backup_list.txt`；只在换清单的时候存在 | 换清单时被 kill 会留下半份，不影响续跑（续跑只认 `backup_list.txt`），下一次换清单时截断重写 |
| `backup_checkpoint.txt` | 一个行号 N：本轮清单的第 1 行到第 N 行都已处理完（成功、失败、mismatch、坏行都算） | 备份一个桶的运行（`-backup-file`、`-resume-backup`；多个桶的备份运行里每个桶各有一份，见不变量 32）每隔 `backup_checkpoint_interval_sec` 写一次，全部做完后再写最后一次；每次都先把结果文件刷盘，写成功后 run.log 记一行 `backup: checkpoint <路径>: row N`。`-resume-backup` 从第 N+1 行接着备份；见不变量 29 |
| `backup_checkpoint.txt.tmp` | 正在写的 checkpoint：写完就改名覆盖 `backup_checkpoint.txt`；只在写 checkpoint 的时候存在 | 写 checkpoint 时被 kill 会留下半份，不影响续跑（续跑只读 `backup_checkpoint.txt`），下一次写 checkpoint 时截断重写 |

`is_check=false` 时不校验普通对象，不写任何对象文件，不创建 owner 目录，仅写 `list_failed.*`。`is_check=true && multipart_check_mode=0`（非文件检查模式）时 `corrupted_mp.txt` / `ok_mp.txt` / `mp_check_failed.*` 不创建。`-check-file` 的结果写到行里 owner 字段指的目录下，行里没有 owner 的落到 `_unknown/`。

### 结果文件行格式

所有结果/处理文件统一用 `\x1f` 分隔、server 字段（key/prefix/marker/ETag）`escapeServerField` 转义（S3 `encoding-type=url` 的编码规则：`/`、`*` 原样，空格 `+`，其余 `%XX`；见不变量 22）。**每个对象行的第三个字段都是对象的 ETag**：普通对象是它的 MD5，多段对象是 `<md5>-<partcnt>`。per-owner 结果文件行格式 `bucket\x1f<escaped-key>\x1f<escaped-etag>`（bucket 来自 CLI 不转义）：`corrupted_objects.txt`、`ok_objects.txt` 的 ETag 是 `<md5>`；`mp.txt` 的是 `<md5>-<partcnt>`，没有 offsets；`corrupted_mp.txt`、`ok_mp.txt` 在 ETag 后面带真实 offsets（`bkt\x1fkey\x1f<md5>-<partcnt>\x1foff0\x1f...`）。处理文件（`list_failed`/`parse_failed`/`check_failed`/`mp_check_failed` 的 .txt 与 .log）按各自补跑链路需要的 `\x1f` 分隔格式写入：
- `list_failed.txt` = `prefix\x1f<marker>`（marker 为空时单字段 prefix）— `-list-file` 解析此格式
- `parse_failed.txt` = 原始输入行（整行，不切分）
- `check_failed.txt` = `bkt\x1fkey\x1f<md5>\x1f<owner>` — 普通对象行多一个 owner 字段，可直喂 `-check-file`/`-backup-file`
- `mp_check_failed.txt` = `bkt\x1fkey\x1f<md5>-<partcnt>\x1f<owner>\x1foff0\x1f...` — 多段对象行在 ETag 后多一个 owner 字段，可直喂 `-check-file`/`-backup-file`
- `list_parse_failed.txt` = `bkt\x1fkey\x1f<服务端返回的原始 ETag>` — 不带 owner；没有 offsets，读不回来（见不变量 4a）
- `.log` 文件用 slog text handler，结构化字段（req_id/bucket/key/http_code/s3_code/err）
- `list_checkpoint.txt` = `discovered\x1f<prefix>` / `cursor\x1f<prefix>\x1f<marker>` / `listed\x1f<prefix>\x1f<起始 marker>\x1f<结束 marker>`（结束 marker 为空 = 最后一页）— server 字段（prefix/marker）`escapeServerField`；根前缀是空字段（`discovered\x1f`、`cursor\x1f\x1f<marker>`、`listed\x1f\x1f<起始 marker>\x1f<结束 marker>`）

### 启动输出 / run.log

run.log 是进程运行日志，路径为`<output_dir>/run.log`。`output_dir_timestamp=true`（默认）时 `LoadConfig` 已先把 `output_dir` 改写为 `<output_dir>_<YYYYMMDD_HHMMSS>`，下述路径均落在该带后缀目录内。`main` 启动时：先 `MkdirAll(output_dir)`，再 append 打开 `<output_dir>/run.log`，构造 `mwOut=MultiWriter(os.Stdout, runLog)` 与 `mwErr=MultiWriter(os.Stderr, runLog)`，`log.SetOutput(mwErr)`（节点隔离/恢复的日志行 / `log.Fatalf` 进 run.log），进度行与 summary 走 `mwOut`。随后打印完整配置快照（ak/sk 屏蔽为 `***`，含 `output_dir_timestamp`）到 `mwOut`；2026-12-02 起快照里也有 `dial_timeout` 和 `response_header_timeout`（此前这两项不在快照里，run.log 看不到读请求实际用的超时；回归钉 `TestPrintConfigNamesTheTimeouts`、`TestPrintConfigNamesTheProgressSettings`）；2026-12-03 起也有两个慢速模式配置项 `failure_threshold` 和 `slow_mode_interval_sec`（看到 `isolated` 行后能对上「多少次失败进的慢速模式、每次等多久」；回归钉 `TestPrintConfigNamesTheSlowModeSettings`）；2026-12-10 起也有三条损坏判定正则 `chunk_sig_regex` / `trailer_regex` / `chunk_size_line_regex`（打印的是生效值：文件没写的显示内置默认；回归钉 `TestPrintConfigNamesTheCorruptionRegexes`）。run.log 全程 append，断点续跑不覆盖。

**这三处输出的第一行都带时间**（2026-12-02 用户指出进度行没有日志时间，随后要求配置快照和汇总也加上）：配置快照的第一行是 `<时间> === config ===`，进度行是 `<时间> [progress] …`，汇总的第一行是 `<时间> === summary ===`。时间来自 `logTime()`（`main.go`）：`log` 包默认的本地时间写法 `2026/12/02 14:29:12`，精确到秒，和 `log.Printf` 写进 run.log 的其他行（`journal: snapshot`、节点隔离）相同。一个块里后面的行属于同一时刻，不另带时间：配置快照一直到 `=== end config ===`，紧跟进度行的 `inflight` 行同理。run.log 是追加写的，续跑时前后几轮的内容连在一个文件里，靠这些时间分清哪一段属于哪一轮。回归钉：`TestPrintConfigOpensWithTheTime`、`TestProgressLineStartsWithTheTime`、`TestSummaryOpensWithTheTime`，判断「一行以时间开头」共用测试辅助函数 `requireLogTime`。在输出里找这些行时按「包含 `=== summary ===`」这类方式匹配，不能假设行首就是它。

## 7. 编译与测试

给执行验收测试的 AI 用的指南在 `docs/ai-test-guide.md`：它说明三条命令（扫描、备份、补完）各自做什么、结果写在哪里，并列出一组可以照着执行的测试用例，每条写明准备、操作和期望。改了这三条命令的行为时，同步修改其中对应的用例。

```bash
# 默认（当前平台）
go build -o chunked_check_tool .

# Linux 二进制（交叉编译，目标机上不需要 Go）
GOOS=linux GOARCH=amd64 go build -o chunked_check_tool-linux-amd64 .
# 或 arm64
GOOS=linux GOARCH=arm64 go build -o chunked_check_tool-linux-arm64 .

# 测试（含 race 检测）
go test -race ./...

# 单文件聚焦
go test -run TestChecker -v ./...
```

Go 1.27 二进制路径：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go`（若不在 PATH，`export PATH=$PATH:/Users/gengyuanzhe/sdk/go1.27.1/bin`）。

### 7.1 端到端冒烟（本地 minio + 真实多段对象）

用于改动后回归：验证 list/check、多段对象的逐 part 检查、owner 分桶、per-owner 行格式、run.log 全链路。整个流程在 `/tmp/chunked-e2e/` 下，**非仓库内容**，可随改随丢。2026-11-27 按本节步骤实跑通过（脚本执行，期望值取自那次运行）。

本地 minio 不识别 `internal-list-mp-offset`，主扫描在 minio 上拿不到 part 边界：多段对象要么进 `mp.txt`（`multipart_check_mode=0`），要么进 `list_parse_failed.txt`（`multipart_check_mode=1`）。逐 part 检查用 `-check-file` 喂入边界来验证（步骤 7）。

**前置**：`/opt/homebrew/bin/{minio,mc}` 已装。minio data dir 与 seed 脚本都放 `/tmp/chunked-e2e/`。

```bash
# 1. 启动 minio（后台，127.0.0.1:9100）
mkdir -p /tmp/chunked-e2e/data
MINIO_ROOT_USER=minioadmin MINIO_ROOT_PASSWORD=minioadmin123 \
  /opt/homebrew/bin/minio server /tmp/chunked-e2e/data \
  --address 127.0.0.1:9100 > /tmp/chunked-e2e/minio.log 2>&1 &

# 2. 配 mc alias + 建 bucket
/opt/homebrew/bin/mc alias set local http://127.0.0.1:9100 minioadmin minioadmin123
/opt/homebrew/bin/mc mb local/testbucket

# 3. seed 5 个正常普通对象 + 1 个损坏普通对象（body 开头是 chunk-sig 头）
mkdir -p /tmp/chunked-e2e/seed
for i in 01 02 03 04 05; do
  head -c 65536 /dev/urandom > /tmp/chunked-e2e/seed/file_${i}.bin
done
/opt/homebrew/bin/mc cp /tmp/chunked-e2e/seed/file_*.bin local/testbucket/data/2026/01/
printf '1000;chunk-signature=0000000000000000000000000000000000000000000000000000000000000000\r\n' > /tmp/chunked-e2e/seed/corrupted.bin
head -c 65536 /dev/urandom >> /tmp/chunked-e2e/seed/corrupted.bin
/opt/homebrew/bin/mc cp /tmp/chunked-e2e/seed/corrupted.bin local/testbucket/corrupted/corrupted.bin

# 4. seed 2 个多段对象，各 2 个 part（5MiB + 1MiB，共 6MB）
#    mp/clean.bin   — 正常 body（ETag <hex>-2）
#    mp/corrupt.bin — 第 1 个 part 的开头是 chunk-sig 头（ETag <hex>-2）
#    helper 代码见本节末尾，存成 /tmp/chunked-e2e/mp-seed/main.go；
#    从仓库目录运行，借用仓库的 SDK 依赖
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/chunked_check_tool
go run /tmp/chunked-e2e/mp-seed/main.go 127.0.0.1:9100 testbucket

# 5. 写 cfg（多段检查关闭，主扫描把多段对象记进 mp.txt）
cat > /tmp/chunked-e2e/cfg.yaml <<'EOF'
endpoints:
  - 127.0.0.1:9100
scheme: http
accounts:
  - ak: minioadmin
    sk: minioadmin123
    buckets: [testbucket]
list_concurrency: 2
check_concurrency: 4
output_dir: /tmp/chunked-e2e/out
output_dir_timestamp: false
is_success_log: true
multipart_check_mode: 0
max_keys: 1000
progress_interval_sec: 2
EOF

# 6. 编译并跑主扫描
go build -o /tmp/chunked_check_tool .
/tmp/chunked_check_tool -c /tmp/chunked-e2e/cfg.yaml -bkt testbucket
```

**期望结果**（testbucket 8 对象）。`<ownerID>` 是 LIST 响应里的 Owner.ID，随 minio 版本和登录用户而不同（2026-11-27 本机是一串 64 位十六进制）；为空时落 `_unknown/`。`<ETAG k>` 是对象 k 的 ETag（`mc stat local/testbucket/<k>` 可见），多段对象是 `<md5>-2`。

| 输出 | 内容 |
|---|---|
| `out/testbucket/run.log`（=== summary === 段） | `list_all: 8 (list_obj: 6 list_mp: 2)` `ok_obj: 5 corrupt_obj: 1 ok_mp: 0 corrupt_mp: 0 list_failed: 0 list_parse_failed: 0 check_failed: 0 mp_check_failed: 0` |
| `out/testbucket/<ownerID>/corrupted_objects.txt` | `testbucket\x1fcorrupted/corrupted.bin\x1f<ETAG corrupted/corrupted.bin>` |
| `out/testbucket/<ownerID>/ok_objects.txt` | 5 行 `testbucket\x1fdata/2026/01/file_0N.bin\x1f<ETAG data/2026/01/file_0N.bin>` |
| `out/testbucket/<ownerID>/mp.txt` | 2 行：`testbucket\x1fmp/clean.bin\x1f<ETAG mp/clean.bin>`、`testbucket\x1fmp/corrupt.bin\x1f<ETAG mp/corrupt.bin>` |
| `out/testbucket/{list_failed,check_failed,mp_check_failed}.txt` | 空 |
| `out/testbucket/run.log` | 含配置快照（ak 明文、sk `***`）+ 进度行 + summary |
| `out/run.log` | 这次运行的记录：`=== accounts ===`、`bucket=testbucket start`、`bucket=testbucket scan ok …`（带这个桶汇总里的数字）、按账户分组的汇总、`buckets=1 ok=1 not_ok=0`（不变量 31） |

```bash
# 7. 多段对象的逐 part 检查：-check-file 喂入两个多段对象的 part 边界（\x1f 分隔）
printf 'testbucket\x1fmp/clean.bin\x1f2\x1f0\x1f5242880\ntestbucket\x1fmp/corrupt.bin\x1f2\x1f0\x1f5242880\n' \
  > /tmp/chunked-e2e/mp-check.txt
/tmp/chunked_check_tool -c /tmp/chunked-e2e/cfg.yaml -bkt testbucket -check-file /tmp/chunked-e2e/mp-check.txt
```

期望 summary：`read: 2` + `ok_mp: 1 corrupt_mp: 1 check_failed: 0 mp_check_failed: 0`。结果落在 `out/_unknown/`（输入行不带 owner）：

| 文件 | 内容 |
|---|---|
| `out/_unknown/corrupted_mp.txt` | `testbucket\x1fmp/corrupt.bin\x1f2\x1f0\x1f5242880` |
| `out/_unknown/ok_mp.txt` | `testbucket\x1fmp/clean.bin\x1f2\x1f0\x1f5242880` |

**multipart_check_mode=1 负向验证**（本地 minio 不识别 `internal-list-mp-offset`，正好验证回落路径）：cfg 改 `multipart_check_mode: 1` 重跑主扫描——minio 返回普通 `<md5>-<N>` ETag → 解析失败 → 两个多段对象都落 `out/testbucket/list_parse_failed.txt`（根目录），summary `list_parse_failed: 2`；不创建 `mp.txt`、`corrupted_mp.txt`、`ok_mp.txt`。header 实际已发出（`TestMpOffsetHeaderListOnly` 单测覆盖）。**正向路径**（offset 检查全链路）需服务端实现该 header 后在真实集群验证：corrupted_mp.txt 行 `bkt\x1fkey\x1f<md5>-<partcnt>\x1foff0\x1f...` 可直喂 `-backup-file`。

**断点续跑**：`output_dir` 是 append 模式，重跑会累加。想干净跑就换 `output_dir`（`sed 's#out#out2#'`）。

**清场**（minio 后台进程 + /tmp 数据）：
```bash
pkill -f 'minio server.*127.0.0.1:9100'
# /tmp/chunked-e2e 视情况删；权限系统可能拒绝 rm -rf，必要时用 rm 逐文件
```

**mp-seed helper**（`/tmp/chunked-e2e/mp-seed/main.go`，非仓库代码）：用仓库的 aws-sdk-go-v2 依赖直接调 CreateMultipartUpload / UploadPart / CompleteMultipartUpload。minio 要求非末段 ≥5MiB，所以两个 part 取 5MiB + 1MiB。`mp/corrupt.bin` 的第 1 个 part 以 `1000;chunk-signature=...` 头开头，其余是 filler——逐 part 检查在 part 1 的 offset 0 命中。helper 没有独立 go.mod，从仓库目录 `go run`。

```go
// Seeds the two multipart objects of the AGENTS §7.1 smoke test on a local
// minio:
//
//	mp/clean.bin   — 6MB of plain filler, in two parts (5MiB + 1MiB)
//	mp/corrupt.bin — the same, but the first part opens with a chunk-signature
//	                 header, as a corrupted upload leaves it on the private
//	                 storage
//
// Run it from the repo directory, which supplies the SDK:
//
//	go run /tmp/chunked-e2e/mp-seed/main.go 127.0.0.1:9100 testbucket
package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func main() {
	endpoint, bucket := os.Args[1], os.Args[2]
	c := s3.New(s3.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String("http://" + endpoint),
		UsePathStyle: true,
		Credentials:  credentials.NewStaticCredentialsProvider("minioadmin", "minioadmin123", ""),
	})
	// minio rejects a non-last part smaller than 5MiB.
	partSizes := []int{5 * 1024 * 1024, 1024 * 1024}
	sig := "1000;chunk-signature=" + strings.Repeat("0", 64) + "\r\n"
	for _, o := range []struct{ key, head string }{
		{"mp/clean.bin", ""},
		{"mp/corrupt.bin", sig},
	} {
		ctx := context.Background()
		created, err := c.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(o.key)})
		if err != nil {
			fmt.Fprintln(os.Stderr, o.key, "CreateMultipartUpload:", err)
			os.Exit(1)
		}
		var parts []types.CompletedPart
		for i, n := range partSizes {
			head := ""
			if i == 0 {
				head = o.head
			}
			part, err := c.UploadPart(ctx, &s3.UploadPartInput{
				Bucket: aws.String(bucket), Key: aws.String(o.key), UploadId: created.UploadId,
				PartNumber: aws.Int32(int32(i + 1)),
				Body:       bytes.NewReader([]byte(head + strings.Repeat("x", n-len(head)))),
			})
			if err != nil {
				fmt.Fprintln(os.Stderr, o.key, "UploadPart:", err)
				os.Exit(1)
			}
			parts = append(parts, types.CompletedPart{PartNumber: aws.Int32(int32(i + 1)), ETag: part.ETag})
		}
		if _, err := c.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
			Bucket: aws.String(bucket), Key: aws.String(o.key), UploadId: created.UploadId,
			MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
		}); err != nil {
			fmt.Fprintln(os.Stderr, o.key, "CompleteMultipartUpload:", err)
			os.Exit(1)
		}
		fmt.Println(o.key, "ok")
	}
}
```

### 7.2 LIST 失败后的 -list-file 闭环

工具不拦截信号（不变量 19），所以没有“中断轮”：`-list-file` 的输入只来自运行中真正失败的页（5xx、超时、连接错误）。复用 7.1 的环境，让一部分 LIST 失败就能验证闭环。下面的步骤由早先的信号中断版本改写而来，**改写后没有重新实跑**；闭环断言本身曾在信号中断场景实跑通过。

```bash
# seed 2000 前缀 × 3 对象（拉长运行，留出停 minio 的时间）
mkdir -p /tmp/chunked-e2e/bulk2 && cd /tmp/chunked-e2e/bulk2
for d in $(seq -w 0 1999); do mkdir -p $d; for f in 1 2 3; do head -c 4096 /dev/urandom > $d/obj_$f.bin; done; done
mc cp --recursive . local/testbucket/bulk2/

# 后台全量扫描；1 秒后停掉 minio，3 秒后重启（check_concurrency 调低可拉长运行便于掐点）
/tmp/chunked_check_tool -c cfg.yaml -bkt testbucket > /tmp/chunked-e2e/listfail.log 2>&1 &
PID=$!; sleep 1; pkill -f 'minio server.*127.0.0.1:9100'; sleep 3
MINIO_ROOT_USER=minioadmin MINIO_ROOT_PASSWORD=minioadmin123 \
  /opt/homebrew/bin/minio server /tmp/chunked-e2e/data \
  --address 127.0.0.1:9100 > /tmp/chunked-e2e/minio.log 2>&1 &
wait $PID; echo "exit=$?"
```

期望：

- summary 里 `list_failed` 非 0；第一轮的 `out_<时间戳>/testbucket/list_failed.txt`（`-bkt testbucket` 的扫描是一次扫描运行，桶的结果在以桶名命名的子目录里）每行 `prefix\x1f<marker>`，marker 是失败那一页的 marker，即上一页的 `NextMarker`（第一页失败的 prefix 为单字段）
- **闭环验证**：`/tmp/chunked_check_tool -c cfg -bkt testbucket -list-file <该轮目录>/testbucket/list_failed.txt` 跑完 `list_failed: 0`，且两轮 `list_all` 之和 == `mc ls --recursive local/testbucket | wc -l`（无丢失无重复的完备性证明）

### 7.3 -check-file / -backup-file 冒烟（复用 7.1 环境）

复用 7.1 的 8 对象数据（5 干净普通 + 1 损坏普通 + 2 个 6MB 两段对象，多段 offsets = `[0, 5242880]`）。要确定性对象数就用全新 data 目录重跑 7.1 步骤 1-4。

**-check-file**（HEAD 之后先比 ETag + 失败分流 + 被改写对象的回落）：

```bash
# 字段分隔符是 \x1f（ASCII Unit Separator）；下面用 <US> 标注，用 printf '\x1f' 手写。
# <ETAG k> 是对象 k 的 ETag（见 7.1 的期望结果），也就是扫描输出的行尾那一栏。
cat > /tmp/chunked-e2e/check-input.txt <<'EOF'
testbucket<US>corrupted/corrupted.bin<US><ETAG corrupted/corrupted.bin>
testbucket<US>data/2026/01/file_01.bin<US><ETAG data/2026/01/file_01.bin>
testbucket<US>mp/corrupt.bin<US><ETAG mp/corrupt.bin><US>0<US>5242880
testbucket<US>mp/clean.bin<US><ETAG mp/clean.bin><US>0<US>5242880
testbucket<US>mp/clean.bin<US><ETAG corrupted/corrupted.bin>
testbucket<US>no-such-key<US><ETAG corrupted/corrupted.bin>
testbucket<US>bad<US><ETAG data/2026/01/file_01.bin>-1<US>100
EOF
# cfg 关键项：multipart_check_mode: 0（-check-file 恒写 ok_objects/ok_mp，无需开两个 success_log）
# （0 验证文件模式无视该配置——mp 输出照常开启，offsets 来自输入行）
/tmp/chunked_check_tool -c cfg.yaml -bkt testbucket -check-file /tmp/chunked-e2e/check-input.txt
```

第 5 行是普通行，HEAD 却说对象是多段的（漂移）；第 6 行的对象不存在；第 7 行的第一个 offset 不是 0，是坏行。

期望 summary：`read: 7` + `ok_obj: 1 corrupt_obj: 1 ok_mp: 1 corrupt_mp: 1 check_failed: 1 mp_check_failed: 0 parse_failed: 1`。文件（全落 `_unknown/`；行尾的 ETag 是 HEAD 返回的，第 5、6 行是输入行带来的）：

| 文件 | 内容 |
|---|---|
| `corrupted_objects.txt` | `testbucket\x1fcorrupted/corrupted.bin\x1f<ETAG corrupted/corrupted.bin>` |
| `corrupted_mp.txt` | `testbucket\x1fmp/corrupt.bin\x1f<ETAG mp/corrupt.bin>\x1f0\x1f5242880`（ETag，再是 offsets，可直喂 -backup-file） |
| `ok_mp.txt` / `ok_objects.txt` | `testbucket\x1fmp/clean.bin\x1f<ETAG mp/clean.bin>\x1f0\x1f5242880` / `testbucket\x1fdata/2026/01/file_01.bin\x1f<ETAG data/2026/01/file_01.bin>` |
| `mp.txt` | `testbucket\x1fmp/clean.bin\x1f<ETAG mp/clean.bin>`（漂移行：行是普通行、HEAD 是多段 → 没有 offsets，不认干净） |
| `check_failed.txt` | `testbucket\x1fno-such-key\x1f<ETAG corrupted/corrupted.bin>\x1f_unknown`（普通行 HEAD 404，按行的类型分流；输入行没有 owner） |
| `parse_failed.txt` | `testbucket\x1fbad\x1f<ETAG data/2026/01/file_01.bin>-1\x1f100` |

这些行里，除了 `parse_failed.txt` 的那一行和 `mp.txt` 的那一行，其余都能直接喂回 `-check-file`。本节的手工步骤在 2026-11-30 改行格式后没有按步骤重跑；同样的场景由 `TestRunCheckFileEndToEnd` 覆盖，整条链路由 `TestRowsFeedBackRealS3` 在本地 minio 上跑通（见本节末尾）。

**-backup-file**（不探测直接中转）：

```bash
# 字段分隔符是 \x1f（ASCII Unit Separator）；下面用 <US> 标注。<ETAG k> 见上文。
cat > /tmp/chunked-e2e/backup-input.txt <<'EOF'
testbucket<US>corrupted/corrupted.bin<US><ETAG corrupted/corrupted.bin>
testbucket<US>mp/corrupt.bin<US><ETAG mp/corrupt.bin><US>0<US>5242880
testbucket<US>mp/clean.bin<US><ETAG mp/clean.bin><US>0<US>5242880
testbucket<US>mp/clean.bin<US><ETAG corrupted/corrupted.bin>
EOF
# cfg 关键项：backup_buckets: {testbucket: backupbucket} + backup_output_dir（先 mc mb local/backupbucket）
/tmp/chunked_check_tool -c cfg.yaml -bkt testbucket -backup-file /tmp/chunked-e2e/backup-input.txt
```

期望 summary：`read: 4` + `backup_ok: 3 backup_failed: 0 backup_mismatch: 1`，**`get_calls: 0`**（零探测的证据——HEAD、下载、读标签、读访问权限都不经过 RangeGetAt 计数路径；备份模式发的 `GET ?acl` 和 `GET ?tagging` 也不计入）。文件与远端：

- `backup_ok.txt` 3 行——**含干净多段**（旧行为是 backup_skipped_clean 跳过）；`backup_skipped_clean.txt` 不存在
- `mismatch.txt` = `testbucket\x1fmp/clean.bin\x1f<ETAG corrupted/corrupted.bin>`（第 4 行是普通行、HEAD 说多段），可喂回 -check-file 重查
- 目标桶三对象 `mc stat` ETag 与源一致（多段 `-2` 形式 = 分段边界保真）；`mc cat local/testbucket/<k> | cmp -s - <(mc cat local/backupbucket/<k>)` 字节级相同
- `.backup_lists/backup-input_<时间戳>.txt` 归档存在

**同一条链路的 Go 测试**：`TestBackupRelayRealS3`（`backup_smoke_test.go`）对着真实 S3 把上面的中转流程跑一遍，核对每个备份对象在备份桶里的 ETag 和字节都与源一致、类型对不上的行进了 `mismatch.txt`、坏行进了 `parse_failed.txt`。它不在默认的 `go test ./...` 里：没有设 `S3_ENDPOINT` 时直接跳过，要单独跑：

```bash
S3_ENDPOINT=127.0.0.1:9100 S3_AK=minioadmin S3_SK=minioadmin123 \
  go test . -run TestBackupRelayRealS3 -v
```

桶名默认 `verify-src`、`verify-dst`（不存在时测试自己建），可以用 `S3_BUCKET`、`S3_BACKUP_BUCKET` 换。

`TestRowsFeedBackRealS3`（`real_s3_test.go`）在同一个端点上跑整条链路，不手写任何行：扫描写出带对象 ETag 的结果行，这些行（多段的补上 offsets）喂给 `-check-file`，两步写出的损坏对象行再喂给 `-backup-file`，核对每个备份的 ETag。上一步写的行读不回来，它就失败。另有两行是给「被改写过」的对象的（行里的 ETag 不是对象现在的）：`-check-file` 按对象现在的样子检查，`-backup-file` 不中转、行进 `mismatch.txt`。桶名默认 `rows-src`、`rows-dst`（`S3_ROWS_BUCKET`、`S3_ROWS_BACKUP_BUCKET` 可换）。这两个和下面的 `TestScanPagesWithV1RealS3` 一起跑：把上面命令里的 `-run TestBackupRelayRealS3` 换成 `-run RealS3`。改了行格式、读入规则或中转逻辑之后跑一次。2026-11-30 发现它是坏的：行格式 11-24 从 `|` 改成 `\x1f`（`bf90354`）时它的输入清单没跟着改，6 行全部进 `parse_failed.txt`；因为没人单独跑它，一直没被发现。已修（输入行和期望行都改成用 `rowSep` 和 `QueryEscape` 拼），并在本地 minio 上跑通。同一天稍晚，结果文件的转义改成服务端的规则（不变量 22）之后，它又多核对三件事：期望行里的 key 不再由测试自己转义，而是取端点自己带着 `encoding-type=url` 列出来的名字（`wireKeys`），所以在真实端点上它核对的是「工具写进文件的名字 = 服务端列出来的名字」；一个名字含空格和 `/ * ~ + %` 的对象走完扫描、`-check-file`、`-backup-file` 三步；开着 `encoding_type_url` 再扫描一遍，写出的行和不开时逐个相同。

`TestScanPagesWithV1RealS3`（`real_s3_test.go`，2026-11-30 加）是工具自己的翻页第一次对着真实服务端跑；上面两个测试的桶都只有一页，从不翻页。它把 `max_keys` 设成 1，`pg/` 下 6 个对象（一个目录加五个对象），每个条目一页，开着和不开 `encoding_type_url` 各扫一遍，核对每个对象恰好出现一次、LIST 一共 7 次。对象名是挑过的：`pg/a one/` 是排在最前的目录，`pg/a two` 恰好排在它和它编码后的名字 `pg/a+one/` 之间，marker 不解码就回传会把它漏掉；其余名字含 `+ ~ %`。把实现改坏两处它都失败：不读 `NextMarker`，停在第一页；marker 不解码就回传，30 秒后失败并报「同一页被反复列举」（这时 minio 把同一页原样再返回一次，扫描不会结束，所以测试带 30 秒的看门狗）。桶名默认 `rows-paging`，可以用 `S3_PAGING_BUCKET` 换。

`TestLongChunkHeaderRealS3`（`real_s3_test.go`，2026-12-10 加）在真实端点上核对超过 128 字节的分块头能被认出来（见不变量 16）。桶里有 6 个普通对象和 3 个多段对象。普通对象：开头是 .NET 写出的 SigV4a 分块头（168 字节）的大小各为 4096、1024、1025 字节，分别走开头加尾部探测、一次读全、刚超过阈值三条路径；开头是大写长度的 HMAC 分块头；结尾是 trailer 标记；一个干净对象。多段对象：第二段开头是 SigV4a 分块头（第二段 1 MiB，以及只有 200 字节的最后一段），加一个干净的多段对象，用 `-check-file` 带分段偏移检查。它不在默认的 `go test ./...` 里，没有设 `S3_ENDPOINT` 时跳过；桶名默认 `rows-long-header`，可以用 `S3_LONG_HEADER_BUCKET` 换。把实现改坏两处（开头探测改回 128 字节、签名改回固定 64 位），在本地 minio 上它都失败。

### 7.4 kill -9 + -resume-dir 冒烟（复用 7.1/7.2 环境）

验证扫描被 SIGKILL 后从 journal 快照断点续跑的闭环（进程不拦截信号，Ctrl-C / kill / kill -9 效果相同：都不执行收尾代码；`list_checkpoint.txt` 是唯一的续跑依据）。步骤已按覆盖式快照改写，断言是从设计和代码推出来的；**在本地 minio 上的重跑待做**，用假 S3 的等价端到端实跑记录附在本节末尾。

```bash
# 数据准备（在 7.1 基础 6 对象 + 7.3 bulk2 6000 之上）：
#   data/2026/02/ 单前缀 3000 对象（3 页，练分页）+ 000multi/ 单前缀 8000 对象（8 页，练中途 cursor）
#   —— mc cp --recursive . 会把 "." 目录本身嵌一层，实际键为 000multi/000multi/obj_*，无碍
# cfg 需 is_success_log: true（完备性并集要 ok_objects.txt 的逐对象行）

# 本地 minio 太快，默认 1800 秒的 tick 永远等不到：cfg-kill.yaml 里把
# list_checkpoint_interval_sec 设为 1（负值启动报错；不配 = 默认 1800 秒）
# 要让 kill 落在扫描中途：17k 对象在本地 minio 上几秒就扫完，check_concurrency 调低拉长运行
/tmp/chunked_check_tool -c cfg-kill.yaml -bkt testbucket > /tmp/chunked-e2e/kill.log 2>&1 &
PID=$!; sleep 3; kill -9 $PID; wait $PID; echo "exit=$?"    # 期望 137
#   exit=0 说明扫描在 kill 之前已经正常结束（没有 LIST 失败时 list_checkpoint.txt 是空文件），不算一次有效的 kill 测试：加数据或调低并发重来

KILL_DIR=<被 kill 那轮的输出目录>       # 时间戳最新的 out_*
US=$(printf '\037')                  # 字段分隔符 \x1f（macOS 自带的 awk 不认 -F'\x1f'，必须这样传变量）
awk -F "$US" '{print $1}' $KILL_DIR/testbucket/list_checkpoint.txt | sort | uniq -c
#   只有三种行：discovered（队列里不带游标的目录；在途、从开头列、还没有任何一页完成的目录；
#   还有一种少见的情况：在途、页都检查完了但还没记下「翻页结束」的目录，它下一页的 marker 是空的，所以也写成 discovered）
#   + cursor（队列里带游标的目录；在途且已有页完成的目录，或带着游标取出、还没有页完成的目录）+ listed（已列未完的页）
#   没有 done。哪几种出现、各几行取决于 kill 的时机；大前缀（000multi/、data/2026/02/）分页中途被杀时才有 listed
#   （list_checkpoint.txt 字段分隔符是 \x1f，不是 |——见不变量 20）
grep 'journal: snapshot' $KILL_DIR/testbucket/run.log | tail -3
#   每份快照一行：queued=N in_flight=M bytes=B took=T；正常情况下最后一行对应盘上的 list_checkpoint.txt，
#   queued+in_flight = 目录行（discovered+cursor）的条数
ls $KILL_DIR/testbucket/list_checkpoint.txt.tmp 2>/dev/null
#   多半不存在；kill 恰好落在写快照的那几毫秒里会留下半个，无害——续跑只读 list_checkpoint.txt，下一轮快照会覆盖它

# 从 journal 续跑（-prefix 必须为空，journal 即扫描范围）
/tmp/chunked_check_tool -c cfg-kill.yaml -resume-dir $KILL_DIR
#   期望退出码 0，summary 里 list_failed: 0

RESUME_DIR=$KILL_DIR                            # -resume-dir 把结果写回原来的运行目录，不新建目录
wc -c $RESUME_DIR/testbucket/list_checkpoint.txt         # 期望 0：续跑轮没有 LIST 失败（上面的 list_failed: 0），扫完后它自己的 list_checkpoint.txt 是空文件
ls $RESUME_DIR/testbucket/list_checkpoint.txt.tmp        # 期望不存在

# 完备性并集。结果文件末行没有换行符 = 被 kill 时写了一半，去掉这一行；文件不存在则不输出
# （某一轮没有这种结果文件时不能报错，也不能重复读上一轮的——所以不用 /tmp 里的中间文件）。
# 周期 flush ≤3s 的尾部损失是设计内行为；该对象由恢复轮重列补回
# <ownerID> 见 7.1（LIST 响应里的 Owner.ID，为空时是 _unknown）。结果行的第 2 个字段是转义后的 key（`escapeServerField`），
# mc ls 给的是原始 key，所以 cut 出第 2 列之后要把转义还原
drop_torn() { { if [ -s "$1" ] && [ -n "$(tail -c 1 "$1")" ]; then sed '$d' "$1"; else cat "$1"; fi; } 2>/dev/null; }
for f in $KILL_DIR/testbucket/<ownerID>/ok_objects.txt $KILL_DIR/testbucket/<ownerID>/corrupted_objects.txt \
         $RESUME_DIR/testbucket/<ownerID>/ok_objects.txt $RESUME_DIR/testbucket/<ownerID>/corrupted_objects.txt; do
  drop_torn "$f" | cut -d "$US" -f2 | python3 -c 'import sys, urllib.parse
for line in sys.stdin: sys.stdout.write(urllib.parse.unquote_plus(line))'
done | sort -u > union.txt
mc ls --recursive local/testbucket | awk '{print $NF}' | sort > mckeys.txt
diff union.txt mckeys.txt      # 期望空（有 mp.txt 的配置把它也并进 union）
```

期望：

- kill -9 退出码 137；`list_checkpoint.txt` 非空，只有 `discovered`/`cursor`/`listed` 三种行，没有 `done`。被杀前只来得及写种子那一份时，文件里只有种子行——续跑等于整轮重扫，损失 ≤ 一个间隔，设计内。
- 续跑轮退出码 0、summary `list_failed: 0`、`journal_snapshot_failed: 0`；**完备性判据 = 两轮对象结果行（撕裂尾行丢弃后）去重并集 == `mc ls` 键集**（diff 空）。**不要用"两轮 `list_all` 求和 == mc 数"**：续跑轮会重列被杀时「已列未完」的页，页上的对象计两次——这是按页记账固有的；被重列那一页上的子目录不会再列两遍（见 §8.6）。
- 补完的那次执行记在 `$KILL_DIR/run.log` 里：先是 `bucket=testbucket skipped` 或 `bucket=testbucket scan ok …` 的结果行，然后是汇总；被杀那一轮在这里只有 `bucket=testbucket start` 一行，没有结果行；续跑轮没有 LIST 失败，扫完后它自己的 `list_checkpoint.txt` 是空文件（0 字节），没有 `list_checkpoint.txt.tmp`。
- 不在被杀轮 `list_checkpoint.txt` 里的目录（被杀前已经做完的）不会被续跑轮碰：例如 `corrupted/corrupted.bin` 属于被杀前就做完的目录时，续跑轮的输出里没有它。
- 恢复轮可再次被 kill / 再次恢复（用同样的命令指向新目录的 list_checkpoint.txt）。
- 负向检查（可选）：拿一个扫完的轮次留下的空 `list_checkpoint.txt`，放进一个空目录后用 `-bkt testbucket -resume-list` 指向那个目录，期望报错 `has no pending directories`、退出码 1、不发任何 LIST、文件不动；复制被杀轮的 `list_checkpoint.txt` 到一个空目录，在副本末尾追加一行 `done\x1fx`，再用 `-bkt testbucket -resume-list` 指向那个目录，期望报错 `unknown journal verb "done"` 并带上行号、退出码 1、文件不动。

**实跑记录（2026-11-28，真实二进制 + 假 S3，`kill -9` 两次、续跑两次，71 项断言全部通过）**

脚本、配置、各轮输出、LIST 日志和快照副本实跑时留在 `/tmp/cct-journal-e2e/`（不进仓库，审查后已清理）。`e2e.py` 一个文件做完全部：进程内起假 S3（`ThreadingHTTPServer`，按路径区分 LIST 和读对象；continuation token 是下一页第一个条目的下标，所以每一轮的页边界相同），用 `subprocess` 起真实二进制，每轮等到第一份周期快照（1 秒）写完、请求数过了阈值（第一轮是一轮完整扫描的 40%，第二轮是剩余部分的 40%）再 `kill -9`。桶：12000 个对象 `e0000-a`…`e11999-a` 和 12000 个目录 `e0000-b/`…（各一个对象 `obj`），排序后交错，共 24000 个对象；`max_keys: 7`，根的每一页都既有对象又有子目录。原来计划的 3000 目录 / 6000 对象的桶对这个假 S3 不到 1 秒就扫完，赶不上第一份周期快照，所以放大了 4 倍。配置：`list_api_version: 2`、`list_concurrency: 4`、`check_concurrency: 4`、`journal_checkpoint_interval_sec: 1`、`output_dir_timestamp: false`（三轮写同一个目录，续跑轮读的 `journal.txt` 就是它接着要覆盖的那个文件）。

| 轮次 | 怎么停的 | `journal.txt` | 快照日志最后一行 |
|---|---|---|---|
| 1 全新扫描 | 假 S3 服务到 19101 个请求后 `kill -9`，退出码 -9（Python 记录的被 `SIGKILL` 杀死的返回码，就是 shell 里看到的 137），没有汇总 | 47946 字节、2297 行：`discovered` 1006、`cursor` 1（根，token 10773）、`listed` 1290（根的 286 页 + 1004 个在途目录），没有 `done` | `queued=0 in_flight=1007 bytes=47946 took=10ms` |
| 2 `-resume-journal` | 服务到 19168 个请求后 `kill -9`，退出码 -9 | 47904 字节、2295 行：`discovered` 1005、`cursor` 1（token 21574）、`listed` 1289 | `queued=2 in_flight=1004 bytes=47904 took=10ms` |
| 3 `-resume-journal` | 跑完，退出码 0，summary `list_all: 2423 ok_obj: 2423 corrupt_obj: 0 list_failed: 0 check_failed: 0` | 0 字节；没有 `journal.txt.tmp` | `queued=0 in_flight=0 bytes=0` |

- 快照本身：目录行数（`discovered`+`cursor`）= 日志里的 queued+in_flight，文件大小 = `bytes`；每一行都是三种行之一、字段数对、转义能往返；两次被杀都没有留下 `journal.txt.tmp`。第一轮队列空、在途 1007，是因为检查落后于列举：没查完的对象约 2000 个（在途目录各 1 个 + 根的 286 页），把 `objCh`（容量 2000）占满了，而取走的目录要等它的对象查完才算做完。
- 续跑从游标开始：第二、三轮根的第一次 LIST 用的就是快照里的 token（10773、21574）；`listed` 记的页（1290、1289）全部从起始 token 重列、结束 token 不变；续跑轮的第一份快照 `queued=1007 in_flight=0 bytes=22146`，正好是上一份快照的 1007 个目录行。
- 没有目录在同一轮里被列两遍：每轮每个 `e…-b/` 目录最多一次 LIST，根的 token 序列连续不重复；第三轮根从 21574 列到 23996 共 347 页，正好是剩下的页。前一轮列过、后一轮又列的目录（第二轮 1013 个：1006 个是被杀时在途的，对象没查完，必须重列；7 个在根最后一条 `listed` 之后的页上，是快照之后、被杀之前列的，设计内重做），没有一个是快照之前已经做完的。
- 完备性：三轮的 `_unknown/ok_objects.txt` 共 24011 行，去重 24000（重查 11 行），key 集合与桶的 24000 个 key 逐个相同；`check_failed.txt`、`list_failed.txt` 为空，没有 `corrupted_objects.txt`、`mp.txt`。
- 100 万行快照：`discovered\x1fd00000001%2F` 到 `d01000000%2F`，1000000 行、24000000 字节，用它 `-resume-journal`，第一份快照 `queued=1000000 in_flight=0 bytes=24000000 took=78ms`（约 308 MB/s，含文件的 fsync；从启动到这行日志 0.17 秒），写出的 `journal.txt` 与输入逐字节相同。按比例外推（**外推，不是实测**）：1000 万行（10 倍）约 240 MB、0.8 秒；1 亿行（100 倍）约 2.4 GB、8 秒。（这是 2026-11-28 的记录，当时一行 24 字节；现在 `/` 不再转义，同样的目录名一行 22 字节，见 §8.9。）
- 断言本身也验过：另建 5 个只改一行的变体（续跑无视游标、不认 `listed` 行、游标提前一页、游标跳到最后一条 `listed` 之后、丢掉 `discovered` 行），跑同一个脚本都有断言失败；丢 `discovered` 行的那次完备性断言报缺 1644 个对象。
- 整机断电没有实跑，fsync 的顺序由单测钉住；私有存储没有参与，假 S3 只是替身——它的 token 是条目下标，页边界每轮相同，`listed` 行跳过子目录依赖这一点（§8.6），私有存储上成不成立没有验证。

**仓库里的版本：`TestJournalScanSurvivesKillAndResumesToEnd`**（`journal_kill_test.go`，2026-11-30）。上面这次实跑的脚本没有进仓库；留在仓库里的是这个测试，只搬了单测覆盖不到的部分。它把工具当成真正的子进程启动（测试程序带一个环境变量标记把自己再执行一次，子进程里调用真正的 `main()`），走真实的命令行参数、配置文件和 `run.log`，`SIGKILL` 两次、续跑两次，核对：

- 被杀的进程死于 `SIGKILL`，没跑完。留下的 `list_checkpoint.txt` 是完整的一份，内容正是设计对那一刻的承诺：根的游标在第一个被扣住的页，从游标起的 3 页各有 1 条 `listed` 行，每个没做完的目录 1 行。目录行数和文件大小等于 `run.log` 最后一条快照日志，没有留下 `list_checkpoint.txt.tmp`。
- 续跑轮的第一份快照正好等于上一份快照的目录行。根从游标页开始列；上一份快照里有 `listed` 行的页和目录都被重列；上一轮做完的目录不会再列。
- 最后一轮退出码 0，`list_checkpoint.txt` 为空，没有失败也没有损坏对象；根列的正好是从游标到桶末尾的每一页。
- 三轮的 `ok_objects.txt` 去重后等于桶里全部的 key（500 个对象加 500 个目录对象）。每个 LIST 的参数和配置一致，没有列过桶里没有的前缀，没有读过桶里没有的 key，`run.log` 里没有 journal 的报错行。

杀在哪里不依赖机器快慢。假 S3 在根列到指定页时扣住之后的每个 LIST，并扣住之前 3 页上对象的 GET：列举停下，4 个检查 worker 停在被扣住的对象上，之后列到的对象没人检查，状态不再变化；测试等到被扣住之后的第二份快照再杀。被杀那一刻哪些子目录的对象还没查完取决于时序，所以测试只对根的行做精确断言，对子目录只要求每个目录一行、`listed` 行的页以空 marker 起止。默认运行，约 4 秒（`-race` 下约 5 秒）；`go test -short` 跳过；Windows 上没有 `SIGKILL`，这个文件不编译。

测试自身也验过：故意改坏五处，每处它都失败——续跑无视游标行、快照丢掉队列里的目录、快照丢掉在途目录、续跑无视 `listed` 行、扫描结束不写最后一份快照。它覆盖不到的（只在单测里钉着）：`fsync` 的顺序、快照失败怎么处理、「结果行先于完成报告」的顺序（它是在状态稳定之后才杀的）。

### 7.5 check-file 被中断后的续跑（`-resume-check`）

check-file 模式（`-check-file`、`-resume-check`）定期写 checkpoint，被 kill -9 之后用它续跑。规则和顺序见不变量 30，做法和备份模式（§7.6）相同，这里只列操作步骤。

```bash
# 被杀那一轮的结果目录：output_dir（output_dir_timestamp=true 时为 output_dir_<时间戳>）
# check_checkpoint.txt 里是一个行号 N：那一轮清单的第 1 行到第 N 行都已处理完

# 续跑：从第 N+1 行接着检查，结果写进本轮自己的结果目录（output_dir_timestamp=false 时就是同一个目录）
./chunked_check_tool -c config.yaml -bkt <bucket> -resume-check <被杀那一轮的结果目录>

# 再次被杀：把最新一轮的结果目录传给 -resume-check

# 检查失败的对象不在续跑范围内，单独重试：
./chunked_check_tool -c config.yaml -bkt <bucket> -check-file <目录>/check_failed.txt
```

- 续跑那一轮的 run.log 里有一行 `check: resume from <目录>: X rows in its list, checkpoint after row N, Y rows to check`。
- 每一轮每写成功一次 checkpoint，run.log 里有一行 `check: checkpoint <结果目录>/check_checkpoint.txt: row N`。被杀的那一轮到了第几行，看它最后一行。
- 被杀那一轮的目录里没有 `check_list.txt`、只有 `check_list.txt.tmp`：那一轮在复制完清单之前就被杀了。用原始清单重新运行 `-check-file`。
- 续跑之前确认上一轮的进程已经退出。`output_dir_timestamp: false` 时，上一轮如果还在运行，会在续跑这一轮换掉清单之后继续写自己的 checkpoint；之后再续跑就会跳过新清单里没处理过的行。
- 续跑不重试失败的对象。被杀过几次，就有几个目录的 `check_failed.txt`（多段对象在 `mp_check_failed.txt`），每个都要用 `-check-file` 各自重试。
- `check_checkpoint.txt` 的内容不是行号（例如整机断电之后它成了空文件）：续跑报错退出。删掉这个文件再续跑，会从清单的第 1 行重做，不会漏。
- **实跑记录（2026-12-04，真实二进制 + 假 S3，`TestCheckFileRunSurvivesKillAndResumesToEnd`）**：清单 60 行；第 29 行的对象在源桶里不存在（HEAD 404）；假 S3 扣住第 31 行的 GET 不回。等 run.log 出现 `row 30` 的 checkpoint 行后 `kill -9`。被杀的那一轮：`ok_objects.txt` 里有第 1 到 30 行（除第 29 行）的结果，`check_failed.txt` 里有第 29 行的结果，清单是完整的 60 行。用 `-resume-check` 续跑到同一个目录：`read: 30`、`ok_obj: 30`；两轮的结果合起来，除第 29 行外每个对象都在 `ok_objects.txt` 里；第 30 行及之前的行没有被重复读取；目录里的清单变成第 31 到 60 行，checkpoint 是 30，没有留下 `.tmp` 文件。故意改坏一处（续跑时照搬上一轮的整份清单、无视 checkpoint），这个测试会失败。被杀那一轮的另一个 worker 会继续处理 checkpoint 之后的行，所以这些行在续跑时会再做一遍（设计内，见不变量 30）。私有存储上没有实跑。

### 7.6 备份被中断后的续跑（`-resume-backup`）

备份模式（`-backup-file`、`-resume-backup`）定期写 checkpoint，被 kill -9 之后用它续跑。规则和顺序见不变量 29，这里只列操作步骤。

```bash
# 被杀那一轮的结果目录：backup_output_dir（output_dir_timestamp=true 时为 backup_output_dir_<时间戳>）
# backup_checkpoint.txt 里是一个行号 N：那一轮清单的第 1 到第 N 行都已处理完

# 续跑：从第 N+1 行接着备份，结果写进本轮自己的结果目录（output_dir_timestamp=false 时就是同一个目录）
./chunked_check_tool -c config.yaml -bkt <bucket> -resume-backup <被杀那一轮的结果目录>

# 再次被杀：把最新一轮的结果目录传给 -resume-backup

# 备份失败的对象不在续跑范围内，单独重试：
./chunked_check_tool -c config.yaml -bkt <bucket> -backup-file <目录>/backup_failed.txt
```

- 续跑那一轮的 run.log 里有一行 `backup: resume from <目录>: X rows in its list, checkpoint after row N, Y rows to back up`。
- 每一轮（`-backup-file` 和 `-resume-backup` 都是）每写成功一次 checkpoint，run.log 记一行 `backup: checkpoint <结果目录>/backup_checkpoint.txt: row N`，N 是这次写进去的行号。被杀的那一轮到了第几行，看它最后一行。
- 被杀那一轮的目录里没有 `backup_list.txt`、只有 `backup_list.txt.tmp`：那一轮在复制完清单之前就被杀了。用原始清单重新运行 `-backup-file`。
- 续跑之前确认上一轮的进程已经退出。`output_dir_timestamp: false` 时，上一轮如果还在运行，会在续跑这一轮换掉清单之后继续写自己的 checkpoint；之后再续跑就会跳过新清单里没处理过的行。
- 续跑不重试失败的对象。被杀过几次，就有几个目录的 `backup_failed.txt`，每个都要用 `-backup-file <目录>/backup_failed.txt` 各自重试。
- `backup_checkpoint.txt` 的内容不是行号（例如整机断电之后它成了空文件）：续跑报错退出。删掉这个文件再续跑，会从清单的第 1 行重做，不会漏。
- 备份一个桶的运行（`-backup-file`、`-resume-backup`；这里的「运行」是备份一个桶的那一次，不是 §7.8 多个桶的备份运行）被 kill -9 时还会在备份桶遗留**未完成的 multipart upload**（kill 时 `AbortMultipart` 不会执行）：普通 LIST 看不到，要用 ListMultipartUploads 排查清理，工具目前没有这个入口。多个桶的备份运行里一个桶备份到一半被杀时相同（不变量 32）。
- 进程在上传之后、写访问权限之前被杀：备份桶里留下一个访问权限是默认值的备份对象，这一行没有结果行；续跑会把这一行再备份一遍并写上访问权限（`TestBackupRunKilledBeforeTheACLIsWrittenResumesAndWritesIt`）。
- **实跑记录（2026-12-03，真实二进制 + 假 S3，`TestBackupRunSurvivesKillAndResumesToEnd`）**：清单 60 行；第 29 行的对象在源桶里不存在（HEAD 404）；假 S3 扣住第 31 行的 GET 不回。等 checkpoint 写到 30 后 `kill -9`。被杀的那一轮：`backup_ok.txt` 里有第 1 到 28 行和第 30 行的结果，`backup_failed.txt` 里有第 29 行的结果，清单是完整的 60 行。用 `-resume-backup` 续跑到同一个目录：`read: 30`、`backup_ok: 30`；备份桶里有 59 个对象（除第 29 行那个）；第 30 行及之前的行没有被重复下载；目录里的清单变成第 31 到 60 行，checkpoint 是 30，没有留下 `.tmp` 文件。两轮的输出里都有 `backup: checkpoint …: row 30` 这一行（被杀那一轮等的就是它）。故意改坏三处（写 checkpoint 前不刷结果文件、在 `Handle` 之前就报告处理完、最后一次 checkpoint 挪到关闭输出之后），这个测试都会失败。被杀那一轮的另一个 worker 会继续处理 checkpoint 之后的行，所以这些行在续跑时会再做一遍（设计内，见不变量 29）。私有存储上没有实跑。

### 7.7 多个桶的扫描运行

单元测试在 `batch_test.go`（假 S3 `batchS3` 同时服务多个桶，记下每个请求用的访问密钥）。真实进程的测试是 `TestBatchScanRunSurvivesKillAndResumesToEnd`（`batch_kill_test.go`，2026-12-19 加）：两个桶各 20 多个对象、`max_keys: 5`。第一次执行在列第一个桶时被 `SIGKILL`；`-resume-dir` 续跑时第一个桶从它的 `list_checkpoint.txt` 接着扫完，第二个桶开始后被杀；再执行一次，第一个桶记 `skipped`，第二个桶接着扫完，退出码 0。核对每个桶的结果行里有它全部的对象、没有失败，以及每次被杀后正在列的那个桶的 `list_checkpoint.txt` 不是空的。杀在哪里不依赖机器快慢：假 S3 扣住某个桶从某一页起的 LIST，测试等它的 `run.log` 里多出两行快照记录再杀。`go test -short` 跳过。`TestJournalScanSurvivesKillAndResumesToEnd`（`journal_kill_test.go`）也改成了对运行目录用 `-resume-dir`。只在假 S3 上验证过，私有存储没有参与。

### 7.8 多个桶的备份运行

备份运行（`-backup-dir` 开始，`-resume-dir` 补完）的规则和固定的顺序见不变量 32，这里只列操作步骤。

```bash
# 1 扫描运行开始写出损坏对象之后，开始一次备份运行：输入是扫描运行的目录
#   每个桶的清单先全部合并好，再逐个桶备份；结果在 backup_output_dir 加时间戳的目录里，一个桶一个子目录
./chunked_check_tool -c config.yaml -backup-dir out_<时间戳>              → backup_out_<时间戳>/<桶名>/

# 只备份一个桶
./chunked_check_tool -c config.yaml -bkt <bucket> -backup-dir out_<时间戳>

# 2 被杀之后，或者退出码是 1（有桶 failed、not_backed_up）：补完，重复执行到退出码为 0
./chunked_check_tool -c config.yaml -resume-dir backup_out_<时间戳>

# 3 合并清单做到一半被杀（运行目录里有的桶没有 backup_list.txt）：-resume-dir 报错并给出重新开始的命令，照它重新开始
./chunked_check_tool -c config.yaml -backup-dir out_<时间戳>

# 4 某个桶的扫描在备份之后才做完：对这个桶再备份一次（一次新的运行，有自己的目录）
./chunked_check_tool -c config.yaml -bkt <bucket> -backup-dir out_<时间戳>
```

- 配置里要有 `backup_output_dir` 和 `backup_buckets`（每个源桶自己的备份桶）。`-backup-dir` 的目录不能就是 `backup_output_dir`：新的运行会删掉每个桶目录里旧的 `.txt`，是同一个目录时删掉的是扫描运行自己的结果。
- 运行目录的 `run.log` 第一行是 `=== backup accounts ===`；`run=new dir=… scan_dir=…` 说明这次执行是新的运行，`run=resume …` 说明是补完。`bucket=<桶名> scan not finished: …` 说明这个桶的扫描还没做完就备份了，扫描做完后要再备份一次（第 4 步）。被杀之后看 `bucket=<桶名> start` 后面有没有结果行，就知道哪个桶做到一半。
- 每个桶的子目录和单桶 `-backup-file` 的结果目录相同：`backup: checkpoint <桶目录>/backup_checkpoint.txt: row N` 说明被杀前 checkpoint 到了第几行；`backup: resume from <桶目录>: X rows in its list, checkpoint after row N, Y rows to back up` 是这次执行从第几行接着做。
- 补完之前确认上一次执行已经退出（理由同 §7.6）。
- 备份失败的对象由 `-resume-dir` 重试：每次执行，每个桶把上一次执行留下的 `backup_failed.txt` 重试一轮。单桶的 `-backup-file` 照旧用 `-backup-file <目录>/backup_failed.txt` 重试。
- `backup_checkpoint.txt` 的内容不是行号（例如整机断电之后成了空文件），或者它的行号比清单的行数还大（它说的是另一份清单）：补完报错退出。删掉这个文件再补完，这个桶从清单的第 1 行重做，不会漏。
- 进程在上传之后、写访问权限之前被杀：备份桶里留下一个访问权限是默认值的备份对象，这一行没有结果行；`-resume-dir` 补完时会把这一行再备份一遍并写上访问权限。
- 单元测试在 `batch_backup_test.go`（假 S3 `batchBackupS3` 同时服务多个桶，记下每个请求用的访问密钥）。真实进程的测试是 `TestBatchBackupRunSurvivesKillAndResumesToEnd`（`batch_backup_kill_test.go`，2026-12-20 加）：两个桶 ab、cd 各 10 个对象。第一次执行在备份 ab 途中被 `SIGKILL`；这时两个桶的 `backup_list.txt` 都已经是完整的 10 行，因为每个桶的清单在 ab 开始之前就全部合并好了。`-resume-dir` 补完时 ab 从它的 checkpoint 接着做完，cd 开始后又被杀；再执行一次，ab 记 `skipped`，cd 从它的 checkpoint 接着做完，退出码 0，末行 `buckets=2 ok=2 not_ok=0 scan_unfinished=0`。核对最后两个备份桶里各有全部 10 个对象、字节和源对象相同，ab 的第 1 个对象只被下载一次（它在行号之前，接着做的执行不再做它），运行目录里没有留下 `.tmp` 文件。这里「清单是完整的」指一个清单文件要么完整、要么不存在：进程被杀不会留下写了一半的清单；补完之后一个桶的 `backup_list.txt` 仍是合并出来的那份 10 行的清单，接着做的执行不改写它；只有开始重试一轮时它才换成失败的行。杀在哪里不依赖机器快慢：假 S3 扣住一个对象的 GET，测试等这个桶的 `run.log` 里出现行号大于 0 的 checkpoint 记录再杀。`go test -short` 跳过。只在假 S3 上验证过，私有存储没有参与。

## 8. list 断点续传（`list_checkpoint.txt`）：核心思路与逻辑

本节讲扫描被 `kill -9` 或整机断电打断之后怎么接着扫，以及 `list_checkpoint.txt` 里三种行各代表什么。必须守住的规则和顺序在不变量 20，操作步骤在 §7.4；这里只讲思路。设计文档是 `docs/superpowers/specs/2026-11-28-overwrite-journal-snapshot-design.md`。

### 8.1 要解决的问题

进程不拦截信号（不变量 19），被杀时不做任何收尾；整机断电、重启、虚拟机被重置也一样，连操作系统都来不及收尾。要能接着扫，就得在运行过程中把进度记到盘上，并且记下来的东西要真的在盘上，不能只停在操作系统的内存缓存里。

十亿级对象不可能逐个记「这个对象检查完了」，那相当于把结果文件再写一遍。所以 journal 退一层，**按目录记**：一个目录（根前缀，或者一个子目录）没做完，就在 `list_checkpoint.txt` 里占一行，它下面的对象成千上万。代价是被杀之后只能恢复到页的粒度，一页里已经检查过的对象会被再检查一遍。

用户的桶可能有 1 亿个对象、差不多 1 亿个目录。所以 `list_checkpoint.txt` 不能是「发生过什么」的历史（那会随运行时间一直变长，续跑时得整个读进内存建表），而是「现在还剩什么」的**快照**：每次快照把所有没做完的目录整体重写一遍，覆盖上一份。文件大小由没做完的目录数决定，做完的目录从文件里消失。

### 8.2 一个目录只有三个去处

一个目录就是一次 LIST 的范围：根前缀，或者某个子目录。列一个目录是一页一页翻的：每返回一页，服务端给一个 marker，下一次请求带上它就得到下一页。

任一时刻，一个已经发现的目录处在三者之一：

1. **在队列里**：还没被列举 worker 取走。队列是先进先出的，worker 从里面取目录来列。
2. **在进度表里**：已经被 worker 取走、还没做完——正在列，或者列完了但对象还没检查完。这样的目录下文叫**在途目录**。进度表是内存里的一张表，记着每个在途目录翻到了哪一页、哪些页已经列出来但还没检查完。
3. **做完了**：两边都不在。

LIST 调用失败的目录不算做完：它到不了「翻页结束」，留在进度表里，每份快照都会写它，续跑时会重列。它的补跑入口仍然是 `list_failed.txt` + `-list-file`（不变量 4a）。

一个目录从队列进入进度表是**一步完成的**：worker 取走它的那一刻（在队列的锁里）就登记进进度表。所以没做完的目录任何时刻都不会两边都不在（同一个目录一轮里被列两次时可能两边都有，见 §8.7）——快照只要在队列的锁里同时读队列和进度表，就能拿到某一时刻的完整状态。

根前缀不特殊：它是队列里的第一个任务，由抢到它的那个列举 worker 翻页。主协程只负责把它放进队列。

**一页「处理完」的定义是整套设计里最要紧的一条：这一页列出来的对象全部检查完、结果行已经交给输出，才算处理完。「列出来了」不算。** 所以每个目录的游标永远停在「第一个还没处理完的页」的起点。

页上的子目录不计入这个条件：

- 子目录在被列出来的那一刻就放进队列，之后作为独立任务交给别的 worker，它自己有自己一页一页的进度。
- 所以一个有 10000 个子目录、没有直接对象的根目录，10 页翻完就是做完，不用等任何子目录处理完。

还有一点容易误解：**列举不等检查。** 一页的对象只要全部进了检查队列，就去列下一页。所以任一时刻会有 1 到 2 页「已经列出来、对象还没检查完」，它们在游标后面，续跑时会被重新列、重新检查。这些页在快照里就是 `listed` 行。

### 8.3 三种行的含义

字段用 `\x1f` 分隔，前缀和 marker 转义后写入（`escapeServerField`），根前缀写成空字段。

| 行 | 含义 | 续跑时 |
|---|---|---|
| `discovered\x1f<前缀>` | 这个目录没做完，要从头列。它是队列里没带起始 marker 的条目，或者是一个在途目录但还没有任何一页完成。还有一种少见的情况：在途目录的页都检查完了，但还没记下「翻页结束」，而它后面已经没有页，这时也写成这种行 | 放进队列，从头列（少见的那种情况会把整个目录重列一遍，不会漏） |
| `cursor\x1f<前缀>\x1f<marker>` | 这个目录没做完，要从 `marker` 开始列。`marker` 是第一个没完成的页的起点；队列里带起始 marker 的条目（来自 `-list-file` 或上一份快照）也是这种行 | 放进队列，从 `marker` 列 |
| `listed\x1f<前缀>\x1f<起始 marker>\x1f<结束 marker>` | `<前缀>` 从 `起始 marker` 开始、到 `结束 marker` 为止的那一页已经列过。`结束 marker` 是这一页返回的下一页 marker，为空表示这一页是最后一页。页上的子目录已经在队列里，本文件里有它们各自的行 | 重列到从 `起始 marker` 开始的一页、并且它返回的下一页 marker 也是 `结束 marker` 时，子目录不再入队；`结束 marker` 不一样说明页的边界变了，子目录照常入队。页上的对象照常重新检查 |

和只追加的日志不同，这个文件里**没有「以最后一行为准」**：整个文件是同一时刻的状态。每个目录自己的那一行（`discovered` 或 `cursor`）通常只出现一次——同一个目录一轮里被列两次时会同时有队列里的行和在途的行，见 §8.7；`listed` 是引用同一个目录的附加行，每个「已经列过、而游标还没越过」的页一行（这一页的对象还没检查完，或者它前面还有一页没检查完），一个目录通常 0 到两三行。

文件里的顺序：先是队列里的目录（按队列顺序），然后是每个在途目录自己的那一行，紧跟它的 `listed` 行。

例子。队列里有 `a/`、`b/`；`c/` 正在被列：第 1 页的对象全部检查完，第 1 页返回的 marker 是 `T1`；第 2 页（从 `T1` 到 `T2`）和第 3 页（从 `T2` 到 `T3`）已经列出来，对象还没检查完：

```
discovered\x1fa/
discovered\x1fb/
cursor\x1fc/\x1fT1
listed\x1fc/\x1fT1\x1fT2
listed\x1fc/\x1fT2\x1fT3
```

续跑时 `c/` 从 `T1` 开始列，重列第 2 页和第 3 页。只要每一页返回的下一页 marker 和 `listed` 行里记的一样，这一页的子目录（上次已经入队，本文件里有它们的行）就不入队；页上的对象重新检查。

根前缀本身是空字符串，所以它的行里前缀那一栏是空的：`discovered\x1f`、`cursor\x1f\x1f<marker>`、`listed\x1f\x1f<起始 marker>\x1f<结束 marker>`。

### 8.4 什么时候写，每次写什么

每写一次叫一次快照（checkpoint），有三个时机：

1. 种子放进队列之后立刻写一次（同步，种子当场落盘）。
2. 之后每隔 `list_checkpoint_interval_sec` 秒写一次，默认 1800，即 30 分钟。
3. 扫描结束时写一次。没有 LIST 失败时，这时队列和进度表都空了，`list_checkpoint.txt` 是空文件——扫完的轮次留下一个空的 `list_checkpoint.txt` 是正常的。有 LIST 失败的目录时，它们留在进度表里，出现在这最后一份文件中（见 §8.2）。

每次写的都是**完整状态**：队列里每个目录一行，然后每个在途目录一行、紧跟它的 `listed` 行。上一份整体被覆盖，不积累。

写的过程是一个固定的顺序，每一步都为了「不漏」：

1. 打开临时文件 `list_checkpoint.txt.tmp`。
2. 锁住队列。到解锁为止，列举 worker 取不出目录，也放不进目录（检查 worker 不受影响，它们不碰队列；进度行也照常打印，队列长度读的是不加锁的计数器）。
3. 复制进度表：每个在途目录从哪里继续列、哪些页已经列过。数据量很小。
4. 把结果文件刷盘并 `fsync`（`Output.FlushAndSync`）。
5. 把行写进临时文件，`fsync` 临时文件，改名覆盖 `list_checkpoint.txt`。
6. 解锁。然后关闭临时文件，`fsync` 目录（让改名在断电后也生效）。

为什么是这个顺序：

- **先复制进度表，再刷结果文件**：进度表里一个页算「完成」，是因为它的对象都报告了完成，而报告完成发生在结果行交给输出之后。先复制、后刷盘，复制到的每个完成都有对应的结果行在这次刷盘的范围内，刷完就在盘上，之后写出的游标才可信。反过来（先刷后复制），刷盘期间落地的完成会进复制，而它的结果行可能没被刷到，文件会声称这一页完成，续跑就跳过一个没检查的页。
- **结果文件 `fsync` 之后才写文件，临时文件 `fsync` 之后才改名，改名是最后一步**：`fsync` 强制操作系统把数据真正写到盘上并等它结束。进程被杀时操作系统还在，缓存里的数据不会丢，所以只防进程被杀时用不着它；整机断电、内核崩溃、虚拟机被重置时缓存会丢，没有 `fsync` 就可能出现「`list_checkpoint.txt` 是新的，而它依赖的结果行没写进盘」，续跑会跳过这些页，工具发现不了。改名是原子的，所以 `list_checkpoint.txt` 永远是一份完整的快照，读的人看不到半份。
- **（列举那边的顺序）子目录先入队，再登记这一页**：快照是从队列和进度表写的。进度表说某一页已经列过（`listed` 行），或者游标已经越过某一页，这一页的子目录就必须已经在队列里，续跑才不会跳过它们、漏掉整棵子树。没有对象的页在登记那一刻就算完成，所以「推完对象再入队」也不够：中间被快照，文件会记下这一页已列过，而子目录两边都不在。

写临时文件或 `fsync` 失败（磁盘满等）：删掉临时文件，在 `run.log` 里记一条错误，扫描继续。旧快照还在，被杀后从旧快照恢复。失败的次数记在汇总的 `journal_snapshot_failed` 里：扫描照常做完，别的数字都正常，只看汇总的人靠这一行发现这一轮的 `list_checkpoint.txt` 可能是旧的，或者根本不存在。

每份快照在 `run.log` 里记一行：未完成的目录数、文件大小、耗时。1 亿目录时一次快照要写几 GB，需要能看到它花了多久。

### 8.5 续跑时会重做什么

入口：一次扫描运行用 `-resume-dir <运行目录>`，它对每个没做完的桶按不变量 31 的做法读桶目录里的 `list_checkpoint.txt` 接着扫；只接着扫一个桶时用 `-bkt <桶名> -resume-list <桶目录>`。两者都不能和 `-prefix` 一起用（细节见不变量 20）。

一句话：**上次快照之后发生的事，`list_checkpoint.txt` 不知道，续跑时会重做。**

| 被杀的时刻 | 盘上留下什么 | 续跑时 |
|---|---|---|
| 两次快照之间 | 上一份快照 | 重做上一份快照之后的进度，最多一个间隔 |
| 正在写临时文件 | 上一份快照完好，另有一个没写完的 `list_checkpoint.txt.tmp` | 同上。临时文件下次写快照时被覆盖 |
| 改名之后 | 新快照 | 重做新快照之后的进度 |
| 快照锁住队列期间完成的页 | 新快照里这一页仍是未完成（进度表是快照开头复制的，之后才完成的页不在复制里） | 重做 |
| 整机断电、重启、虚拟机被重置 | `list_checkpoint.txt` 要么是完整的上一份，要么是完整的新一份，两者依赖的结果行都已经在盘上 | 同「两次快照之间」或「改名之后」。上一份快照之后写入、断电时还留在操作系统缓存里的结果行可能丢（通常是最后几十秒，但不是保证），它们是快照之后的进度，续跑会重做 |

重做的上限是一个快照间隔的工作量，再加上每个正在翻页的目录的一两页。间隔越短损失越小，写盘越多。

**只保证不漏，不保证不重复。** 不漏的根据是三条固定的顺序：取出即登记（§8.2：没做完的目录不会两边都不在）、子目录先入队再登记这一页（§8.4：进度表说已经列过的页，子目录一定在队列里，会一起写进文件）、先复制进度表再刷结果文件最后写文件（§8.4：文件里的游标只越过结果行已经落盘的页）。

续跑那一轮在自己的输出目录里写自己的 `list_checkpoint.txt`（`output_dir_timestamp=false` 时和被杀轮是同一个目录、同一个文件——所以它要等种子读完才开始写快照），可以再次被杀、再次续跑。把各轮的结果文件合起来、去掉重复行，就是完整结果。

### 8.6 `listed` 行记着的页，续跑时子目录不会被列两遍

续跑时，带 `cursor` 的目录会从游标把那一页重新列一遍。这一页上的子目录，如果上次已经列过，就是同一份快照里的行，续跑一开始就已经放进了队列。重列时再把它们入一遍，它们和下面的每一层都会在这一轮里被列两遍。

所以快照里多了一种 `listed` 行，写明「哪些页已经列过」。续跑时只把这几行记进一张很小的表（`Lister.listedPages`，键是「前缀、页起始 marker、页结束 marker」），重列到这些页时跳过页上的子目录。两个细节：

- **为什么需要 `listed` 行，不能一律跳过游标那一页的子目录**：游标指向的页不一定是被杀前列过的。worker 可能刚翻到这一页就被杀，这一页的子目录还从来没入过队，快照里也没有它的 `listed` 行；一律跳过就会把它们漏掉。只有 `listed` 行说「列过」的页才跳。
- **为什么要比结束 marker**：被杀的那一轮只列过「从起始 marker 到它当时的结束位置」这一段。如果续跑时同一页的边界往后挪了（`max_keys` 调大、两次运行之间桶里有删除、服务端的分页 bug 时有时无），这一页的尾巴上是它从来没列过的内容，那里的子目录不在队列里。只按起始 marker 认页会把它们一起跳过，整棵漏掉。两头都对得上才跳过，对不上照常入队，最多重复。

这张表很小：它只记被杀时「已经列出来、对象还没检查完」的页，最多二十几页（每个在途目录一两页），通常几十条。只有子目录的页没有对象，列完就算完成，续跑时不会被重列；只有对象的页没有子目录可重复。所以 `listed` 行只在「一页里既有对象又有子目录」时起作用。

重列那一页上的**对象**仍然会被重新检查，这是按页记账固有的代价。

续跑轮重列这些页时照常登记它们，所以它自己的快照会带上同样的 `listed` 行；再被杀、再续跑，还是跳过。有一个例外：续跑轮的**第一份**快照是在它刚读完种子、进度表还空着时写的，没有 `listed` 行。在它和「重列那些页」之间被杀，下一次续跑会把那些子目录再入队一次——重复，不是漏。

**对服务端的一个要求**：跳过要成立，同一个页边界必须返回逐字节相同的 marker——续跑时从同一个起始 marker 请求，得到同一页，返回同一个结束 marker。marker 是真实 key，天然成立。

### 8.7 一个目录在一轮里可能被列两次

两种情况会让同一个目录在一轮里被列两次：服务端的分页 bug 让同一个子目录在下一页再出现一次（根 `AGENTS.md` §5）；或者续跑时页的边界对不上，这一页的子目录被再次入队，而其中有的目录自己已经有了一行（正在列，或者带着游标）。

工具不去重，那需要记住所有入过队的目录。为了保证这样也不会漏，进度表给每一页记下**它自己的起始 marker**（请求这一页时用的 marker），两次列举的页各记各的，快照里的游标和 `listed` 行不会把两次列举混在一起：游标只越过「从头到这里都检查完」的位置，`listed` 行写的是这一页真正的起点和终点。如果把一页的起始 marker 记成「上一页的结束 marker」，两次列举交错时它可能是另一次列举的页，`listed` 行就会指向一个从没列过的页，续跑匹配上它就会跳过没见过的子目录。被杀之后最多重做。

### 8.8 读不了的时候

`-resume-list` 读文件是逐行读的：`discovered` 行让目录入队、从头列，`cursor` 行让目录带着 marker 入队，`listed` 行进小表。不建全量表，内存等于正常扫描时队列的大小。

以下情况都报错，**什么都不扫**，照常打印汇总，退出码 1，这一轮也不写快照（`output_dir_timestamp=false` 时 `list_checkpoint.txt` 正是本该被覆盖的那个文件，不能拿它去覆盖）：

- 文件打不开、读出错。
- 最后一行没有换行符。快照只通过改名产生，进程被杀不可能留下半行；真遇到了，说明文件被截断过（整机崩溃、手工改动）。在途目录排在文件最后，悄悄丢掉最后一行可能把它们丢掉。
- 坏行，包括旧格式（只追加）的 `done` 行——那种文件不是快照，不做迁移，用原命令重跑。
- 一个目录行都没有（空文件，或只有 `listed` 行）：上一轮已经扫完，或者路径不对。续跑什么都不扫却正常退出，看起来像完成了。

续跑要用和被杀那一轮相同的 `max_keys`。不同的话页的边界会变，边界对不上的页子目录照常入队——不会漏检，只可能重复。工具不检查这一点。

### 8.9 代价

每份快照把整个文件重写一遍。文件大小由没做完的目录数决定：按 10 个字符的目录名、每行 22 字节算，1 亿目录约 2.2 GB（目录名 30 个字符时约 4.2 GB；spec §7 的实测外推，1 亿的规模没有实测）。在「目录很多、每个目录里对象很少」的桶上，一页 LIST 列出 1000 个子目录而 worker 一次只消化一个目录，队列开始后不久就涨到接近全部的目录数，几乎每一份快照都是满的。

写一份的时间，两个来源的实测都已含文件的 fsync：本机单测（`TestWriteJournalSnapshotWritesStraightFromTheQueue`）20 万行 4.4 MB 用 16–27 ms，约 160–270 MB/s；真实二进制 100 万行 24 MB 用 78 ms，约 308 MB/s（§7.4 末尾的实跑记录，当时的行是 24 字节）。按这两个速率外推（**外推，不是实测**），1 亿行约 2.2 GB 要 7–14 秒；这段时间列举是停着的（检查不受影响）。默认 30 分钟一次，占比很小。

写盘的总量等于快照份数乘以每份的大小，间隔是唯一的调节手段：1 亿目录扫 24 小时，间隔 1800 秒（默认）约 48 份、约 106 GB，被杀后最多重做 30 分钟；间隔 3600 秒约 24 份、约 53 GB，最多重做 1 小时；间隔 600 秒约 144 份、约 317 GB，最多重做 10 分钟。

没有 LIST 失败的目录时，扫完之后 `list_checkpoint.txt` 是空文件；有失败时，失败的目录留在这最后一份里（见 §8.4）。写快照的那段时间里（1 亿行约 7 到 14 秒）新旧两个文件并存，约 4.4 GB。

队列本身的内存（1 亿目录约 3.2 GB）和 journal 无关，是现在的扫描方式就有的；把队列放到盘上是预留的优化，这次没做（§9.1）。

### 8.10 一个例子

扫描一个桶，快照间隔 1 小时：

| 时间 | 发生了什么 |
|---|---|
| 10:00 | 启动，根前缀放进队列。10:00 的快照只有一行 `discovered\x1f` |
| 10:00–11:00 | 根前缀第 1 页的对象全部检查完，这一页列出了子目录 `a/` 和 `b/`；`a/` 做完；`b/` 翻到一半：第 1 页检查完、返回 marker `T1`，第 2 页（从 `T1` 到 `T2`）已列出来、对象还没检查完 |
| 11:00 | 快照，内容见下 |
| 11:02 | 被 `kill -9` |

11:00 的 `list_checkpoint.txt`（`a/` 已经做完，不出现）：

```
cursor\x1f\x1f<根前缀第 2 页的 marker>
cursor\x1fb/\x1fT1
listed\x1fb/\x1fT1\x1fT2
```

续跑时读这个文件：根前缀从第 2 页接着翻；`b/` 从 `T1` 开始列，重列从 `T1` 到 `T2` 的那一页——只要它返回的下一页 marker 还是 `T2`，这一页的子目录不再入队，页上的对象重新检查；`a/` 不在文件里，不会被碰。

## 9. 已知遗留项（改动时留意，非阻塞）

来源：SDD ledger 的 deferred minors（见 `.superpowers/sdd/2026-09-03-chunked-check-tool/progress.md` 与 `.superpowers/sdd/2026-11-05-resume-journal/progress.md`）。

- **`newWorker`/`newSlowMode` 空端点除零**：两者都做 `workerIdx % len(cfg.Endpoints)`，`endpoints` 为空时对零取模 panic（`newWorker` 还拿取模结果索引 `cfg.Endpoints`）。`LoadConfig` 上游校验 `endpoints` 非空，故不会触发。取模之外无越界保护（对非空的 `endpoints`，取模结果天然在界内）。
- **NewOutput 部分初始化失败的 goroutine/file 泄漏**：brief 继承的设计，仅 `os.OpenFile` 失败时触发（罕见启动期磁盘错误）。修复需偏离 brief。
- **bufio flush 错误大部分仍静默丢弃**：周期 ticker 的 flush 和 `Close` 时的 flush 不检查 `Flush` 错误；只有 journal 快照调用的 `FlushAndSync` 会把 flush / fsync 的错误返回给快照（快照失败记日志、计入汇总的 `journal_snapshot_failed`、上一份保留，见不变量 20），`.log` 文件不在其中。`bufio.Writer` 的 flush 失败一次之后一直带着那个错误，之后的 `Flush` 不再尝试（2026-11-30 用 Go 1.27.1 的小程序验证过）：那个结果文件这一轮剩下的行都写不进去，每一份后来的快照也因为 `flush results: flush …` 而失败。汇总里 `journal_snapshot_failed` 不是 0 是这种情况唯一的迹象。无 Write/Close race guard（标准使用契约）。
- **per-owner writer goroutine 的 MkdirAll/OpenFile 失败静默丢弃该行**：罕见启动期磁盘错误，第 N 个 owner 目录建不出来时该 owner 的结果行会丢，但其他 owner 不受影响。
- **行号记录不说明自己属于哪一份清单，断电后可能被当成新清单的行号记录**（留作将来的优化；用户 2026-12-22 判断目前不太会出现断电、系统崩溃，先不改）。备份开始重试一轮、扫描开始新一轮重查时，`putRunList` 的顺序是「新清单写进 `.tmp` 并 fsync → 删行号记录 → 对目录 fsync → 改名成清单」。对目录 fsync 失败时工具只记一行日志就继续（多桶的运行里这行只到终端，不进 `run.log`），在 NFS、FUSE 上这次调用成功但不起作用。这几种情况下，如果恰好在「删行号记录之后、改名落盘之前」断电或系统崩溃，磁盘上会是「新清单 + 旧行号记录」：旧行号记录说的是上一轮的清单已经做完，而下一次执行只拒绝「行号大于清单行数」，所以会把新清单当成已经做完，或者从它的中间开始做，开头的行不再重查、重试。两次执行同时运行时也会留下同样的状态（不变量 29）。进程被杀不会出现，因为删除和改名都已经交给了操作系统；接着做的时候清单和行号记录都不改写（2026-12-22 起），所以只有一轮开始时有这个窗口。将来的做法：行号记录里除了行号，再写上清单文件的修改时间（`<行号> <修改时间>`），读的时候和目录里清单文件的修改时间比较，对不上就拒绝；删掉行号记录再补完会从清单第 1 行重做，不会漏。不要只写清单的行数：上一轮的行全部失败时，新清单的行数和上一轮相同，认不出来。非测试代码约 35 行（`backup_checkpoint.go`、`backup_list.go`、`main.go`、`batch.go`、`batch_backup.go`），测试里手写行号记录的地方约 40 处要跟着改。代价：复制结果目录时没有保留修改时间（例如不带 `-p` 的 `cp -r`），行号记录会对不上。改动更小的办法是「对目录 fsync 失败时报错停下」，它只挡得住 fsync 报错，挡不住 NFS、FUSE 和两次执行同时运行。

### 9.1 journal 遗留项（2026-11-06 review 轮 deferred，M=Minor / N=Nit）

- **M1（已解决 2026-11-24）：key 含 `\n` 或 `|` 破坏 journal 行格式**：已用 `\x1f` 分隔 + 转义统一解决（现在是 `escapeServerField` 写、`QueryUnescape` 读）（全工具规则，见不变量 22），`TestSnapshotEmitsCursorWithPipeOrNewlineMarker` 是回归钉。
- **N1：`FlushAndSync` 在 `out.Close()` 之后调用会永久阻塞**：写手 goroutine 已退出、flush 请求无人应答。现有接线不可达：不变量 20 的 ④（`journalRun.Stop()` 先于 `out.Close()`）锁死时序。**修复触发条件**：未来有人改动关停顺序或新增 `FlushAndSync` 调用点时，顺手加"Close 后返回而非阻塞"守卫。
- **N2（已解决 2026-11-28）：journal.go 内存注释措辞过头**：旧（只追加）设计的进度表还留着「发现了、还没写进文件」和「做完了、还没写进文件」两类目录，注释里的「不随桶规模增长」说过头了——上限是一个 checkpoint 间隔内新发现的前缀量。改成覆盖式快照后进度表只放「已取出、没做完」的目录（数量 ≈ 列举并发度 + LIST 失败的目录），做完即删，内存不随一轮做过多少目录增长，注释（`JournalTracker` 的 Memory 段）和实现一致。
- **队列放到盘上是预留的优化，这次没做**：1 亿目录在队列里约 3.2 GB（spec §7 实测外推），这和 journal 无关，也不在本次改动范围。将来的做法：子目录入队时追加写进 `todo.log`，内存只留接下来要处理的一小段，快照只记「处理到哪个位置」和在途目录；本设计的规则（子目录先入队再登记这一页、spec §5.6 的三条不漏、`listed` 行）原样保留。代价是运行中途依赖磁盘、续跑要带走两个文件。用户 2026-11-28 决定这次不做；做法和代价见 `docs/superpowers/specs/2026-11-28-overwrite-journal-snapshot-design.md` §7。
- **N3（已解决 2026-11-27）：测试直接改写包级 `journalCheckpointInterval` 的恢复纪律**：快照间隔改为配置项后，作为参数传给 checkpoint 循环，测试直接传入自己要的间隔。包级变量已删除，不再妨碍 `t.Parallel()`。

## 10. 工作流约定

- 实现性改动遵循 TDD：先写失败测试，再实现，再跑测试，再 commit。
- 每个 commit 聚焦一个职责（feat/fix/refactor 前缀）。
- `chunked_check_tool` 二进制已 `.gitignore`，不要提交。
- `.superpowers/` 目录是 SDD 工作区（ledger、brief、review package），已 gitignore，不要提交。
- 改动涉及多文件接口（`S3API`、`Lister.Run` 签名、`Output` 方法、`Stats` 字段）时，先在 ledger 或 PR 描述记录决策，再改。
- **工具自身不做历史版本兼容**：本工具是单机运维工具，不是给外部长期消费的库。改配置字段/文件格式/接口时，**不要**加 retired-field guard、旧格式兼容、迁移提示等回溯代码——旧配置/旧文件直接报错或失效即可，由使用者重新生成。代码里不保留对已删配置项/已删代码路径的检测守卫。
