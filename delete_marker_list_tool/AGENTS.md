# AGENTS.md — delete_marker_list_tool

本文件面向在本仓库工作的 AI 代理（和人类工程师），说明项目意图、模块边界、关键不变量与已知遗留项。改动前请先读完本文件对应章节。

## 1. 项目意图

本工具是删除清理的**前置侦察**：扫全桶多版本列举，把所有 delete marker 落盘成 `delete_markers.txt`。下游工具（另行实现）读取该文件，逐条执行 `DeleteObject(bucket, key, VersionId)` 完成真正删除。

配置里可以写多个账户，每个账户有多个桶。一次运行按配置的顺序把它们扫完，每个桶的结果放在自己的子目录里；没扫完的桶用 `-resume-dir` 补扫。设计文档：`../docs/superpowers/specs/2026-12-14-list-tool-batch-scan-design.md`

**本工具只读不删**。不做内容校验、不做备份、不做多段探测——这些是 chunked_check_tool 的职责。

设计文档：`../docs/superpowers/specs/2026-11-12-delete-marker-list-tool-design.md`

## 2. 技术栈

- Go 1.27（`go.mod` module `delete_marker_list_tool`）
- `github.com/aws/aws-sdk-go-v2/config` + `service/s3` v1.114.10、`smithy-go` v1.28.9（**Pin 不升级**——`ListObjectVersions` 把 `<Version>`/`<DeleteMarker>`/`<CommonPrefixes>` 解析到独立 slice，按 XML 标签区分；升级需回归验证）
- `gopkg.in/yaml.v3`（配置）
- TLS：`scheme=https` 时 `InsecureSkipVerify=true`（对齐 chunked_check_tool）

**用 `ListObjectVersions` 不用启发式区分**：AWS SDK 把 `<Version>`/`<DeleteMarker>`/`<CommonPrefixes>` 解析到独立 slice 字段，靠 XML 标签区分——key 以 `/` 结尾的真实版本不会被误判成 common prefix（曾经 minio-go 的 channel API 把三者合并到一个 channel、丢源标签，导致 `94-abc-0/` 这类 key 在 mode 2 漏统计）。

## 3. 模块布局

| 文件 | 职责 |
|---|---|
| `main.go` | 命令行参数的解析（`parseCommandLine`）和退出码（`runCommandLine`）、`options`、参数能不能一起用的检查（`checkOptions`）、`run`（读配置后交给 `runBatch`；用 `isRunDir` 认 `-resume-dir` 的目录）、`resolveEntries`（`-prefix`/`-retry` 到扫描起点的转换）、配置快照打印（sk 掩码）。无信号处理器 |
| `config.go` | `Account` 和 `Config` 结构体、`LoadConfig`（YAML，带默认值 + 校验 + 时间戳后缀重写）、`validateAccounts`、`forBucket`（按桶取密钥和子目录）、`buckets`（按配置的顺序列出要扫的桶） |
| `batch.go` | `runBatch`：按配置的顺序逐个桶调用 `scanBucket`，写整批目录的 `run.log`；`scanBucket`：一个桶的完整流程（检查桶、扫描、汇总），结束后写 `scan_status.txt`；`isHTTPResponse`：区分「存储给了应答」和「没有得到应答」；`resumeBucket`：补扫时按 `scan_status.txt` 决定一个桶是跳过、从 `list_failed.txt` 接着扫，还是删掉旧结果后从头扫；`clearBucketResults`：从头扫描之前删除桶目录里上一轮的结果文件；`versioningState`：把查到的多版本状态归成 `Enabled`、`Suspended`、`never_enabled`、`unknown` |
| `s3client.go` | `S3Client`（s3.Client 包装）、`ListVersionsPage(ctx, bkt, prefix, recursive, keyMarker, versionIDMarker) (*VersionPage, error)`（page-at-a-time：每调一次返回一页 Version+DeleteMarker+CommonPrefixes）、`BucketExists`、`SetLogger`（cfg.DebugLog=true 时注入 Debug-level slog，打每次请求的 marker req/resp/err）。transport 调优对齐 chunked_check_tool；`BucketVersioning`：查询桶的多版本状态（`GetBucketVersioning`）；SDK 解析这个应答时只找 `Status` 元素，分不清「从来没有开启过」和「正文为空或是别的元素」，所以 `keepResponseBody` 把应答正文留下来，由 `parseVersioningConfiguration` 严格判断 |
| `lister.go` | `Lister`：mode 1 单流 + mode 2 BFS 两种驱动；分页循环在 worker 内部（keyMarker/versionIDMarker 是局部变量，失败时即续传点）；不再有 `isCommonPrefix` 启发式（AWS SDK 按 XML 标签区分 Version/DeleteMarker/CommonPrefixes）；`recordListFailed` 从 `*awshttp.ResponseError` 提 StatusCode + reqID；`checkEntries`：mode 1 只能有一个扫描起点，`Lister.Run` 和补扫都先用它检查 |
| `queue.go` | 无界前缀队列（slice + mutex + cond），ctx-aware Pop，`SignalDone` 终止。对齐 chunked_check_tool/queue.go 形态，砍掉 Drain（无优雅退出） |
| `output.go` | `Output`：两个 writer goroutine（delete_markers / list_failed）+ slog listLogger；`\x1f` 行分隔符；server 字段（key/versionID/markers）落盘前统一 `url.QueryEscape`（边界 B）；list_failed.txt 惰性 open；3 秒定时 flush；`Close` 报出 `delete_markers.txt` 写入失败的错误，`Sync` 把它已经写出的内容落到磁盘 |
| `stats.go` | atomic.Int64 计数器 + `StatsSnapshot` + `PrintSummary` |
| `progress.go` | `ProgressPrinter`（per-worker 本地计数 + 阈值打印）+ `QueueSnapshot`（mode 2 队列/inflight 快照） |

## 4. 架构与流程

### 总体流程

```mermaid
flowchart TD
    Start([main]) --> Check[检查参数能不能一起用]
    Check --> LoadCfg[LoadConfig<br/>YAML + 默认值 + 校验]
    LoadCfg --> Batch[打开整批目录的 run.log<br/>记下每个账户]
    Batch --> Next{还有没扫的桶吗}
    Next -->|有| Take[取下一个桶<br/>用它所属账户的密钥]
    Take --> Decide{补扫时看 scan_status.txt}
    Decide -->|是 ok| Skip[跳过这个桶]
    Decide -->|是 failed| GoOn[从 list_failed.txt 的位置接着扫]
    Decide -->|没扫完，或不是补扫| Top[删掉旧结果<br/>从头扫]
    GoOn --> Preflight[检查桶能不能访问]
    Top --> Preflight
    Skip --> Next
    Preflight -->|存储没有应答| Stop[整批停止并报错]
    Preflight -->|存储说桶不能用| NotScanned[记为没扫成]
    Preflight -->|能访问| Ver[查询多版本状态<br/>结果写进整批的 run.log]
    Ver -->|从来没有开启过| SkipVer[跳过这个桶<br/>不建结果文件]
    Ver -->|开启或暂停| Scan[扫描这个桶<br/>结果写进它的子目录]
    Ver -->|查询失败| NotScanned[记为没扫成]
    Scan --> Summary[打印这个桶的 summary]
    Summary --> Status[结果写到磁盘之后<br/>写 scan_status.txt]
    Status --> Recorded[记下这个桶这一轮的结果]
    NotScanned --> Recorded
    Recorded --> Next
    Next -->|没有| BatchSummary[整批汇总<br/>有桶没完成就报错]
```

### mode 1 — 单流递归

```mermaid
flowchart TD
    Init["keyMarker, versionIDMarker = entry.KeyMarker, entry.VersionIDMarker"] --> Loop{IsTruncated?}
    Loop -->|是| LV["ListVersionsPage<br/>recursive=true<br/>用 keyMarker/versionIDMarker"]
    LV --> Err{err?}
    Err -->|有| Failed["recordListFailed(prefix, keyMarker, versionIDMarker, err)<br/>返回 err"]
    Err -->|无| Iter[遍历 page.Versions]
    Iter --> Count[IncrVersions + localCount++]
    Count --> IsDM{IsDeleteMarker?}
    IsDM -->|是| Write[WriteDeleteMarker<br/>key/vid/lastModified]
    IsDM -->|否| Thresh
    Write --> Thresh{localCount &gt;= interval?}
    Thresh -->|是| Print[MaybePrint + reset]
    Thresh -->|否| NextMarker
    Print --> NextMarker["keyMarker, versionIDMarker = page.NextKeyMarker, page.NextVersionIDMarker"]
    NextMarker --> Loop
    Loop -->|否| Done
```

### mode 2 — BFS delimiter 并发

```mermaid
flowchart TD
    Init["inflight.Add(1)<br/>queue.Push(root prefix)"] --> Spawn[spawn N workers]
    Spawn --> W1[worker 1]
    Spawn --> W2[worker 2]
    Spawn --> WN[worker N]
    W1 --> Pop1["Pop prefix"]
    W2 --> Pop2["Pop prefix"]
    WN --> PopN["Pop prefix"]
    Pop1 --> LV1["ListVersionsPage<br/>recursive=false<br/>keyMarker/versionIDMarker"]
    Pop2 --> LV2["ListVersionsPage"]
    PopN --> LVN["ListVersionsPage"]
    LV1 -->|Version| Consume["遍历 page.Versions<br/>仅 <Version> → IncrVersions<br/>仅 <DeleteMarker> → markers.txt + IncrDeleteMarkers<br/>lc.count++"]
    LV1 -->|CommonPrefix| Enq["inflight.Add(1)<br/>queue.Push(prefix)<br/>IncrCommonPrefixes + lc.count++"]
    Enq --> Q[(无界 queue)]
    Q -->|Pop| Pop1
    Consume --> Thresh{"lc.count >= interval?"}
    Enq --> Thresh
    Thresh -->|是| Print["MaybePrint + lc.count=0"]
    Print --> Dec
    Thresh -->|否| Dec
    Dec["defer inflight.Add(-1)"]
    Dec --> Check{inflight == 0?}
    Check -->|是| Done["SignalDone + worker 退出<br/>唤醒其他阻塞 Pop 的 worker"]
    Check -->|否| NextPage{IsTruncated?}
    NextPage -->|是| LV1
    NextPage -->|否| Pop1
```

**终止不变量（Add-before-Push）**：入队新前缀必须先 `inflight.Add(1)` 再 `queue.Push`。违反会让 worker 提前看到 `inflight==0` → `SignalDone` → 漏扫子目录。

**终止由 worker 事件触发**：worker 处理完一个 entry（`defer inflight.Add(-1)` 已减计数）后检查 `inflight.Load() == 0`，归零时该 worker 调 `q.SignalDone()` 唤醒其他阻塞 Pop 的 worker 退出。归零时无在处理条目，不可能有并发 push（push 来自在处理条目发现 common prefix），故 SignalDone 不会误杀未处理条目。无轮询 goroutine。

## 5. 关键不变量（改动前必须守住）

1. **行分隔符 `\x1f`**：行格式 `bkt\x1fkey\x1fversion_id\x1flastModified`。**绝不**改回 `|`——chunked_check_tool 用 `|`，但本工具因 key 含 `|` 会导致漏删（marker 永远删不掉），刻意换 `\x1f`。`output.go` 的 `rowSep` 常量不可改。

2. **`version_id` 字面量 `"null"` 是合法值**：S3 开版本控制之前写入的旧版本对象返回字面量字符串 `"null"` 作为 VersionId。下游删除工具必须原样透传，不要当空值。本工具原样写入结果文件，不做特殊处理。

3. **AWS SDK 按 XML 标签区分 Version/DeleteMarker/CommonPrefixes**：`ListObjectVersions` 输出三个独立 slice，**没有启发式**。`ListVersionsPage` 把 Version/DeleteMarker 摊平到 `VersionEntry{IsDeleteMarker: bool}`、把 CommonPrefixes 放到 `VersionPage.CommonPrefixes`。**不可**加任何"key 以 `/` 结尾即 common prefix"的启发式——曾经 minio-go 合并 channel 导致 `94-abc-0/` 这类 key 在 mode 2 漏统计。
   - null 版本对象的 VersionID 是 `"null"` 字符串（非空），按 AWS SDK 返回原样透传

4. **mode 2 BFS 终止不变量——Add-before-Push**：每入队一个新前缀**先** `inflight.Add(1)` **再** `queue.Push`。违反会导致 inflight 提前归零 → 提前终止 → 漏扫子目录。对齐 chunked_check_tool/AGENTS.md §4.7。

5. **`list_failed.txt` 惰性创建**：文件不存在 = 无失败，文件存在 = 至少一次失败，空行 = 空前缀失败。**不可**在 NewOutput 时创建空文件（会破坏"文件存在即有失败"契约）。`output.go` 的 `writeListFailedLine` 在首次调用时 lazy open。

6. **无自动重试、无桶内断点、无优雅退出**：工具不自己重试，没扫完的桶由使用者用 `-resume-dir` 补扫；不记录一个桶内部扫到了哪里，扫描途中被打断的桶在补扫时从头扫。**不可**加自动 retry、记录扫描进度的 journal、signal handler（与 chunked_check_tool 不同；spec §9 非目标）。

7. **无 NodePool 无节点恢复**：mode 2 worker 用原子轮询绑 endpoint，失败即记 `list_failed` 继续。**不可**引入节点隔离/重绑/恢复探测（spec §9 非目标）。

8. **`output_dir_timestamp` 同级后缀规则**：trim trailing `/` 或 `\`，append `_<YYYYMMDD_HHMMSS>`。**不是**子目录嵌套（`./out/` → `./out_<stamp>` 而非 `./out/_<stamp>`）。对齐 chunked_check_tool/config.go:93-106。

9. **run.log 第一个 open**：先于任何输出文件。`mwOut = io.MultiWriter(os.Stdout, runLog)`，`mwErr = io.MultiWriter(os.Stderr, runLog)`。sk 在配置快照里掩码为 `***`。对齐 chunked_check_tool/main.go:102-110。

10. **记录文件统一 URL 编码（双边界不变量）**：所有 `\x1f` 行文件（delete_markers.txt / list_failed.txt）的 server 字段（key、versionID、prefix、keyMarker、versionIdMarker）一律 `url.QueryEscape` 编码态落盘，**与 `encoding_type_url` 配置无关**；读取侧（`parseRetryLine`、下游 cleanup 工具）一律先 `url.QueryUnescape` 解码。两个固定边界保证编解码各恰一次：
    - **边界 A（s3client 出口，`decodeWire`）**：`encoding_type_url=true`（服务端确实在 wire 上编码过）→ 解码恰一次；`false` → 不动。此后工具内部（BFS 前缀、翻页 marker、逐条目 key）恒为原始形态。
    - **边界 B（Output 写文件）**：无条件 `QueryEscape` 恰一次——只见原始形态，不可能双重编码。
    - **不可**在别处做编/解码（会双重编码或双重解码）；**不可**对原始值做 `QueryUnescape`（`encoding_type_url=false` 时 key 含字面 `%XX`/`+` 会被破坏）。invalid_keys.txt 路由已随本不变量移除（编码后行永不被撕裂）。

11. **aws-sdk-go-v2 v1.114.10 ListObjectVersions**：响应 `Versions` / `DeleteMarkers` / `CommonPrefixes` 三个独立 slice，按 XML 标签区分。`ListVersionsPage` 把 Version + DeleteMarker 摊平到 `VersionEntry`（IsDeleteMarker 区分），CommonPrefixes 放到 `VersionPage.CommonPrefixes`。升级 aws-sdk-go-v2 需重验三 slice 是否仍按 XML 标签区分（spec §4.1）。

12. **已知偏差——versions 在 mode 2 对"以 / 结尾的目录 key"少统计，不修**：自研 S3 有 quirk——`delimiter=/` 列举时以 / 结尾的 key（如 `97-abc-0/`）被折叠到 `<CommonPrefixes>`，但用 `prefix=97-abc-0/` + `delimiter=/` 再列举时**不返回 `97-abc-0/` 本身**作为 Version（目录标记 quirk）。mode 2 的 BFS re-list 踩在这个 quirk 上，目录 key 本身作为 Version（vid 通常是 `"null"`）被静默丢失，导致 `versions` 比 mode 1 少。`scanned = versions + delete_markers + common_prefixes` 也因此有同向偏差。
   - **delete_markers.txt 完整正确**——`<DeleteMarker>` 是独立 XML 标签，不走 CommonPrefix 路径，所有 delete marker 都会被列出。这是工具的真正产出，不受 quirk 影响。
   - **不修的原因**：versions 是诊断指标，不是产出。修复需要 CommonPrefix re-list 改用 recursive（无 delimiter），会失去 shard 内部多级细分（并发度下降）。诊断指标的 cosmetic 偏差不值得牺牲并发。
   - **`version_id == "null"` 不是判断标志**：`"null"` 是版本控制前旧对象的合法 VersionId（AWS 标准），不是目录标记标识。过滤 vid=null 会误伤所有版本控制前的旧对象，偏差更大。
   - **mode 1 无此问题**：recursive 列举不分 shard，目录 key 本身作为 Version 直接返回。

13. **`-retry <file>` 与 `-prefix` 互斥**：`-retry` 读文件每行一个 RetryEntry，初始 BFS 入队用该列表（去重保序，按 prefix+marker 三元组去重）。mode 1 + 多 entry 报错（`Lister.Run` 在 `list_type==1 && len(entries)>1` 时报错）；mode 1 + 单 entry retry 文件不报错——从该 entry 的 marker 续扫该 prefix。`-retry` 文件不存在 = 硬退出（`resolveEntries` 调 `readRetryEntries`，文件缺失在 BFS 启动前报出）。`-retry` 模式下 `list_failed.txt` 仍会记新失败，可多次 `-retry list_failed.txt` 续传；但 `output_dir_timestamp: true`（默认）时每次运行目录不同，retry 文件需指向上一轮的 `<output_dir>_<ts>/<桶名>/list_failed.txt`。`-retry` 必须和 `-bkt` 一起给（`main.go` 的 `checkOptions`）。

14. **`-retry` 是 next-marker 页级续传**：每行格式 `prefix\x1fkeyMarker\x1fversionIdMarker`（三字段均为 URL 编码态，读取时 `parseRetryLine` 解码）——失败 prefix 已扫完的最后一页的 next-marker 被写入 `list_failed.txt`，retry 时从该 marker 起续扫（不重扫已扫页）。`list_failed.txt` 行格式：`<编码prefix>\x1f<编码keyMarker>\x1f<编码versionIdMarker>\n`，三个 marker 都空 = 从第一页扫（含 root prefix）。prefix/markers 含 `\x1f`/`\n` 等撕裂字符无碍——文件恒为编码态，行结构不会破。`ListVersionsPage` 是 page-at-a-time：worker 分页循环里 `keyMarker`/`versionIDMarker` 是局部变量，失败时它们的值就是这次失败请求用的 marker = 续传点，直接 `recordListFailed(prefix, keyMarker, versionIDMarker, err)`——无 channel、无时序依赖、不可能丢 marker。

15. **密钥只从 `accounts` 读**：配置里的 `accounts` 列表每项是一组 `ak`、`sk` 和它的 `buckets`，工具按列表的顺序逐个桶扫描。`Config.AK`、`Config.SK` 不对应任何配置项（yaml 标签是 `-`），由 `Config.forBucket` 按桶所属的账户填入。启动时检查四件事：列表至少一项；每项的 `ak`、`sk`、`buckets` 都填了；桶名能当目录名；同一个桶名只出现一次。桶名是结果子目录的名字，重名会让两组密钥的结果混在一起。

16. **每个桶的结果在自己的子目录里**：`<output_dir>_<时间戳>/<桶名>/`，里面的文件和单桶运行时一样。不同账户的桶不能写进同一个文件：结果行只记桶名，不记用的是哪组密钥。

17. **`scan_status.txt` 在结果文件写到磁盘并关闭之后才写**：`Output.Sync` 先把结果落到磁盘，`Output.Close` 报出写入失败的错误，两者有一个出错，`scanBucket` 就返回错误、不写 `scan_status.txt`，整批停止（`scanStatus`）。内容只有 `ok` 和 `failed`。文件不存在表示这个桶这一轮没有留下「扫完了」的记录：可能没有正常扫完，可能是扫描前的检查没通过，也可能是它从来没有开启过多版本、被跳过了（见第 23 条）。顺序反过来，或者结果写不进去还写 `ok`，补扫会把一个结果不完整的桶当成扫完了。

18. **检查桶时没有得到 HTTP 应答，整批停止；得到应答但存储说这个桶不能用，记为没扫成并继续下一个桶。** 区分办法在 `batch.go` 的 `isHTTPResponse`：没有得到应答时，SDK 的错误虽然也是 `*awshttp.ResponseError`，但里面的 `StatusCode` 是 0。

19. **从头扫描一个桶之前，先删掉它目录里上一轮的三个结果文件**（`batch.go` 的 `clearBucketResults`：`delete_markers.txt`、`list_failed.txt`、`scan_status.txt`）。不删的话，从头扫一遍的结果会和旧的结果重复。**删除的顺序是先 `scan_status.txt`、最后 `delete_markers.txt`**：删除中途停下时留下的是一个没有状态文件的桶，下一次补扫会从头扫它；先删结果的话，可能留下一个状态是 `ok`、却没有结果的桶，补扫会跳过。**带 `-retry` 的运行不删**：它是接着扫，补到的结果追加在原来的文件后面。

20. **`-resume-dir` 只接受一次运行的目录，并按每个桶的 `scan_status.txt` 决定它怎么扫**（`batch.go` 的 `resumeBucket`）。

    目录由 `main.go` 的 `isRunDir` 认：`run.log` 里有账户列表。某个桶自己的目录里也有 `run.log`，给成它会报错；不报错的话，所有桶会被从头扫进那个桶的目录里。读出的失败位置先用 `checkEntries` 检查，通过了才删旧文件；不通过时桶目录里的文件都不动。
    - 是 `ok`：跳过。
    - 是 `failed`，并且 `list_failed.txt` 存在而且不是空文件：从文件里的位置接着扫，补到的结果追加在原来的文件后面；旧的 `list_failed.txt` 和 `scan_status.txt` 在开始前删除。
    - 其他情况（没有 `scan_status.txt`、内容不是这两个词、是 `failed` 但没有 `list_failed.txt` 或者它是空文件）：当作这一轮没有扫完，删掉旧的结果文件后从头扫。

    把没扫完的桶当成扫完了，下游的删除工具就会漏掉这些删除标记，所以拿不准时一律从头扫。空文件不能当位置用：`readRetryEntries` 读一个空文件，得到的是「从整个桶的开头扫」。

21. **`scan_status.txt` 的内容只有 `ok` 和 `failed` 两种。** 写它的代码只能写这两个词，读它的代码把别的写法都当作没有扫完。

22. **列举返回了错误、却没有失败的列举请求时，整批停止并返回这个错误**（`scanStatus`）。这不是「有位置没扫到」，而是列举没能开始，例如 mode 1 给了多个起点。这时不写 `scan_status.txt`：记成 `failed` 会让补扫找不到可以接着扫的位置，只能从头重扫。

23. **一个桶只在两种情况下不扫描**（`batch.go` 的 `versioningState`）。一是它的查询应答是一个没有 `Status` 的 `VersioningConfiguration`，也就是它从来没有开启过多版本：这时跳过它，汇总里记为 `no_versioning`，算作完成。二是查询失败（用户 2026-12-15 定）：查询出错（包括超时）、没有权限、返回了不认识的状态，以及存储回 200 但正文为空、是别的元素、或者 `Status` 没有内容，都算失败。失败时整批的 `run.log` 里写 `versioning=unknown` 和原因，这个桶按没扫成处理：不建结果文件，继续下一个桶，补扫时重新查询。其余情况都要扫描。`Enabled` 和 `Suspended` 都要扫描：暂停的桶里仍然有删除标记，暂停期间不带版本号删除对象也会产生删除标记。SDK 自己分不清「正文为空、是别的元素、`Status` 没有内容」这三种应答和「从来没有开启过」，所以应答正文由工具自己判断（见第 3 节的 `s3client.go`）。
    - 每个查过的桶在整批的 `run.log` 里占一行：`bucket=<桶名> versioning=<状态>`。被跳过的桶也只占这一行，不另外再打一行（用户 2026-12-15 定）。这一行在查到之后马上写入，不等这个桶扫完：一个桶可能要扫几个小时。
    - 被跳过的桶不建结果文件、不写 `scan_status.txt`，所以补扫时会再查询一次。

24. **整批的 `run.log` 不打开桶的目录就能看清每个桶的结果**（用户 2026-12-15、2026-12-16 定）。每个桶扫完时的那一行（`done`，或者有列举请求失败时的 `failed`）带着这个桶自己汇总里的六个数字：`scanned`、`versions`、`common_prefixes`、`delete_markers`、`list_failed`、`total_sec`（`bucketResult.numbers`），和它目录下 `run.log` 里 `=== summary ===` 那一块相同。最后的汇总按账户分组：先写一行账户（`accountLine`，和运行开头的那一行相同），再写这个账户下面的每个桶，每个桶一行，然后是下一个账户。扫描过的桶带着这六个数字，没扫成的桶是 `bucket=<桶名> not_scanned err=<原因>`。桶扫完时的那一行，只在查询多版本状态失败时省略原因，因为它已经写在紧挨着的 `versioning=unknown` 那一行里。补扫时上一轮已经扫完的桶记为 `skipped`，汇总里也是 `bucket=<桶名> skipped`、不带数字（`statusSkipped`）：它这一轮没有扫描，写成数字 0 会让人以为这个桶没有删除标记。进度行（`[progress]`）只写到终端和桶自己的 `run.log`，不写进整批的 `run.log`。

## 6. 约束

- 单 `package main`，独立 `go.mod`，与 chunked_check_tool / list_only 平级
- HTTP transport 调优对齐 chunked_check_tool：`MaxIdleConnsPerHost: 32`、`IdleConnTimeout: 90s`、`dial_timeout` 默认 10s 兜底黑洞 IP、optional `ResponseHeaderTimeout`
- `UsePathStyle: true`（ip:port 节点更安全，避免 DNS 子域）
- 无 `-nextmarker` / `-check-file` / `-list-file` / `-backup-file` flag
- `list_type` **必须显式配置**（1 或 2），不给默认值——模式选择是正确性关键，按"校验类参数默认零值+强制显式配置"原则不设默认（与 chunked_check_tool 不同，那里 list_type 默认 2）
- 未知 YAML 字段被忽略；`accounts` 必填，`chunked_check_tool` 的 `config.yaml` 里没有它
- 工具对存储发三种请求：检查桶能不能访问（`HeadBucket`）、查询多版本状态（`GetBucketVersioning`，即 `GET /?versioning`）、列举版本（`ListObjectVersions`）。私有存储在查询多版本状态上和 AWS 一致（用户 2026-12-15 告知，没有实测）

## 7. 遗留任务（已知未决/未来工作）

1. ~~**key 含 `\n` 的 marker 仍会撕裂行**~~：已随"记录文件统一 URL 编码"不变量解决（`\n` 编码为 `%0A` 落盘，行永不撕裂）。

2. **同一秒内启动两次**（`output_dir_timestamp: true`）：两次运行用同一个带时间戳的目录，后一次从头扫描每个桶之前会删掉前一次写的结果。不能用「目录已存在就拒绝」来防：`output_dir_timestamp: false` 时目录本来就可以已经存在，再次运行就是从头重扫。

3. **无优雅退出**：Ctrl-C / kill -9 丢尾部整行，run.log 里 summary 不会打出来。未来如需可加 chunked_check_tool 的两段式 SIGINT handler + journal——但 spec §9 明确非目标，加之前需重新评估。

4. **下游删除工具已实现**：`../delete_marker_cleanup_tool/` 读 `delete_markers.txt`（按文件格式契约无条件 `url.QueryUnescape` 解码 key/versionID），逐条 HEAD/DELETE。删除按 version-id 幂等——重复行无害。

5. **`queue.Pop` 空等时每次起临时 goroutine 桥接 ctx 到 cond**：`queue.go` 的 Pop 在队列空时，每次都 `make(chan struct{})` + 起一个 goroutine 监听 `ctx.Done()` 后广播 cond，`cond.Wait()` 醒来后 `close(stop)` 销毁。8 worker 突发间隙各自进 Pop 空等会反复起 goroutine。更优解是 queue 构造时起一个常驻 ctx-watcher goroutine，所有 Pop 共享——但稳态下队列持续有货（大桶），空等只在收尾，收益不抵改动风险，暂不修。

## 8. 相关文档

- 设计文档：`../docs/superpowers/specs/2026-11-12-delete-marker-list-tool-design.md`
- 实现计划：`../docs/superpowers/plans/2026-11-12-delete-marker-list-tool.md`
- 批量扫描的设计文档：`../docs/superpowers/specs/2026-12-14-list-tool-batch-scan-design.md`
- 批量扫描的实现计划：`../docs/superpowers/plans/2026-12-14-list-tool-batch-scan.md`
- 跳过从来没有开启过多版本的桶的设计文档：`../docs/superpowers/specs/2026-12-15-list-tool-skip-unversioned-buckets-design.md`
- 它的实现计划：`../docs/superpowers/plans/2026-12-15-list-tool-skip-unversioned-buckets.md`
- chunked_check_tool AGENTS.md（约定参考）：`../chunked_check_tool/AGENTS.md`
