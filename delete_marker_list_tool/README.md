# delete_marker_list_tool

枚举多版本桶内所有 delete marker（删除标记），输出机器可读列表供下游删除工具消费。

## 作用

多版本桶每次"无版本号删除"（即 `DeleteObject` 不带 `VersionId`）都会留下一个 delete marker——S3 里的一种特殊版本，记录"某时刻某 key 被删除了"。长期运行后桶里会积累大量 marker，需要全量清理。

本工具扫全桶多版本列举，把所有 delete marker 落盘成 `delete_markers.txt`，后续由另一个独立工具读取该文件，逐条执行 `DeleteObject(bucket, key, VersionId)` 完成真正删除。**本工具只读不删**。

## 编译

```bash
# 本机
go build -o delete_marker_list_tool .

# Linux amd64（交叉编译，目标机不需要 Go）
GOOS=linux GOARCH=amd64 go build -o delete_marker_list_amd64 .

# Linux arm64
GOOS=linux GOARCH=arm64 go build -o delete_marker_list_arm64 .
```

生成的二进制可直接 scp 到 Linux 服务器运行，不需要目标机安装 Go 或运行时依赖（静态编译）。

## 运行命令

```bash
# 扫描配置里的所有桶（默认 mode 2 BFS 并发扫描），按配置里的顺序一个接一个
./delete_marker_list_tool -c config.yaml

# 只扫其中一个桶
./delete_marker_list_tool -c config.yaml -bkt mybucket

# 只扫这个前缀下面的内容
./delete_marker_list_tool -c config.yaml -bkt mybucket -prefix data/2026/

# mode 1 单流递归（小桶/调试用，config 里设 list_type: 1）
./delete_marker_list_tool -c config.yaml

# 失败位置续扫：上一轮跑完后这个桶的 list_failed.txt 存在，
# 把它当 retry 文件，只从失败的位置继续扫这个桶。与 -prefix 互斥。
./delete_marker_list_tool -c config.yaml -bkt mybucket -retry <prev_output_dir>/mybucket/list_failed.txt

# 补扫：把这一轮没扫完的桶扫完，结果写回这一轮的目录
./delete_marker_list_tool -c config.yaml -resume-dir out_20261214_103000
```

## 命令参数

| flag | 必填 | 说明 |
|---|---|---|
| `-c` | 是 | 配置文件路径（YAML） |
| `-bkt` | 否 | 只扫这一个桶，桶名要在配置的 `accounts` 里。不给就扫配置里的所有桶 |
| `-prefix` | 否 | 每个桶都从这个前缀开始扫，默认空（整个桶）。与 `-retry` 互斥 |
| `-retry` | 否 | 某一个桶的 `list_failed.txt`，只从文件里记下的失败位置继续扫这个桶。必须同时用 `-bkt` 指明是哪个桶；与 `-prefix` 互斥；mode 1 + ≥2 entry 时报错（每行的格式见"`-retry`：只补一个桶"） |
| `-resume-dir` | 否 | 某一次运行生成的目录，补扫里面没扫完的桶，结果写回这个目录。不能和 `-prefix`、`-retry` 一起用；可以和 `-bkt` 一起用，只补这一个桶（见"补扫"） |

无其他 flag。不支持 `-nextmarker`、`-check-file`、`-list-file`、`-backup-file`、`-resume-list`、`-resume-journal`（这些是 chunked_check_tool 的文件输入/断点续跑 flag，本工具刻意砍掉）。

## 补扫

一轮运行结束后，如果有桶没扫完，用 `-resume-dir` 把它们补上：

```bash
./delete_marker_list_tool -c config.yaml -resume-dir out_20261214_103000
```

后面的目录是那一轮运行生成的带时间戳的目录。工具靠目录里的 `run.log` 中有账户列表来认它；给成别的目录会报错，包括某个桶自己的目录（它里面也有 `run.log`）。补扫以当前的配置为准，结果写回这个目录。工具逐个桶查看它子目录里的 `scan_status.txt`：

- **`ok`**：跳过，不重扫。
- **`failed`**：读出同目录 `list_failed.txt` 里的失败位置，只从这些位置往后扫，包括后面的页和这期间发现的子目录。补到的删除标记追加到这个桶原来的 `delete_markers.txt` 后面。开始之前，旧的 `list_failed.txt` 和 `scan_status.txt` 先删掉，补扫结束后留下的只有这一轮新的失败。读出的位置在当前模式下没法开始时（mode 1 不能从多个位置开始），工具报错并停下，桶目录里的文件不动。
- **没有 `scan_status.txt`**，或者它的内容不是 `ok`、`failed`（比如写到一半进程被杀）：这个桶这一轮没有扫完，从头扫。开始之前先删掉它目录里旧的 `delete_markers.txt` 和 `list_failed.txt`。

补扫结束后如果还有桶不是 `ok`，再执行一次同样的命令。同一个位置反复失败时，这个桶目录下的 `list_failed.log` 记着每次失败的原因（HTTP 状态码、错误信息）。

补扫的汇总里，上一轮已经扫完而被跳过的桶记为 `bucket=<桶名> skipped`，不带数字。它的数字在同一个 `run.log` 里上一轮的汇总中。检查没通过的桶（例如桶不存在）每次补扫都会重新检查：能访问了就被扫描，仍然不能访问就再次记为 `not_scanned`。

补扫途中进程又被打断的桶，下一次补扫时从头扫。工具不记录一个桶内部扫到了哪里：单个桶的断点续传不在本工具的范围内。

`-resume-dir` 可以和 `-bkt` 一起用，只补这一个桶。它不能和 `-prefix`、`-retry` 一起用。

## `-retry`：只补一个桶

`-retry` 后面是某一个桶的 `list_failed.txt`，必须同时用 `-bkt` 指明是哪个桶：

```bash
./delete_marker_list_tool -c config.yaml -bkt mybucket -retry out_20261214_103000/mybucket/list_failed.txt
```

工具读出文件里的失败位置，从这些位置往后扫这个桶，之前扫过的部分不重复。它不删旧结果。补到的删除标记写到哪里，取决于 `output_dir_timestamp`：

- **默认（`true`）**：每次运行新建一个带时间戳的目录。补到的结果写在新目录的 `<桶名>/delete_markers.txt` 里，和上一轮的结果不在一个文件里，要合并之后才能交给删除工具。
- **`false`**：每次运行用同一个目录，补到的结果追加在原来的 `delete_markers.txt` 后面。

只补一个桶、又想让补到的结果落回原来的文件，用 `-resume-dir <这一轮的目录> -bkt <桶名>`。要补的桶不止一个时也用 `-resume-dir`。

`list_failed.txt` 每行的格式是 `prefix\x1fkeyMarker\x1fversionIdMarker`，三个字段都是 URL 编码的（`-retry` 读取时解码），所以 prefix 或 marker 里含 `\x1f`、换行这类字符也不会让一行断开。空 marker 表示从第一页扫。这个文件也可以自己写：每行一个目录名，例如 `photos%2F`。

mode 1（单线程）只能从一个位置开始，所以这个文件只能有一行。多于一行时工具报错并停下，提示改用 `-prefix`，这时桶目录里的文件不会被动。

## 配置

`config.yaml` 示例：

```yaml
endpoints:
  - 10.0.0.1:9000
  - 10.0.0.2:9000
scheme: http                        # http 或 https（后者忽略证书校验）
accounts:                           # 每个账户一组 AK/SK，下面列出它的桶；工具按这里的顺序逐个桶扫描
  - ak: <access-key-1>
    sk: <secret-key-1>
    buckets: [ab, cd, ef]
  - ak: <access-key-2>
    sk: <secret-key-2>
    buckets: [gh]
list_type: 2                        # 1=单流递归, 2=BFS delimiter 并发（必须显式设，不给默认值）
list_concurrency: 8                 # mode 2 的 worker 数；mode 1 忽略
output_dir: ./out                   # 输出目录
output_dir_timestamp: true         # true=output_dir 追加 _YYYYMMDD_HHMMSS 同级后缀（./out → ./out_20260908_175201）隔离每次运行; false=固定用 output_dir
progress_interval: 5000             # 进度行间隔（处理条目数）
dial_timeout: 10                    # TCP 建连超时秒数（黑洞 IP 默认 10s 兜底）
response_header_timeout: 0           # 等服务端响应头超时秒数（0=不限）
latency_window_sec: 60              # 请求时延统计窗口秒数（progress 的 latency_avg/max 每 N 秒重置）
debug_log: false                   # true=打每次 ListObjectVersions 请求的 marker 诊断行到 run.log
max_keys: 500                       # 每页 MaxKeys，必填 1..1000（用于检测服务端 short-response quirk）
encoding_type_url: false            # true=请求带 EncodingType=url（wire 防护，仅影响协议层）；记录文件与它无关，恒为 URL 编码态
repair_next_vid_marker_on_short_response: false # true=短响应触发时按 a/b/c 规则修复 NextVersionIdMarker（兼容服务端翻页 quirk）
```

| 字段 | 类型 | 默认 | 必填 | 说明 |
|---|---|---|---|---|
| `endpoints` | []string | — | 是（≥1） | ip:port 列表（mode 2 worker 轮询绑） |
| `scheme` | string | `http` | 否 | `https` 时 `InsecureSkipVerify=true` |
| `accounts` | []account | — | 是（≥1） | 每项有 `ak`、`sk`、`buckets`；sk 在 run.log 掩码为 `***`。同一个桶名在列表里只能出现一次。桶名要能当目录名：不含 `/`，也不是 `.` 或 `..` |
| `list_type` | int | — | 是 | **必须显式设**：1=单流递归，2=BFS delimiter 并发；不给默认值（正确性关键） |
| `list_concurrency` | int | `8` | 否 | mode 2 的 worker 数；mode 1 忽略 |
| `output_dir` | string | `.` | 否 | 输出目录 |
| `output_dir_timestamp` | bool | `true` | 否 | true=追加同级时间戳后缀隔离运行 |
| `progress_interval` | int | `5000` | 否 | 进度行间隔（处理条目数） |
| `dial_timeout` | int64 | `10` | 否 | TCP 建连超时秒数 |
| `response_header_timeout` | int64 | `0` | 否 | 等响应头超时秒数；0=不限 |
| `latency_window_sec` | int | `60` | 否 | 请求时延统计窗口秒数；progress 的 latency_avg_ms/max_ms 每该秒数重置 |
| `debug_log` | bool | `false` | 否 | true=打每次请求的 marker 诊断行（req/resp/err）到 run.log，排翻页异常用；false 零成本静默 |
| `max_keys` | int | — | 是 | 每页 MaxKeys，必填 1..1000（S3 上限 1000，超过服务端截断）；客户端用此值检测"截断了却没返回满"的服务端翻页 quirk |
| `encoding_type_url` | bool | `false` | 否 | true=请求带 `EncodingType=url`，wire 上 server 字段 URL 编码（防 `\x1f` 等 XML 1.0 非法控制字符撕裂反序列化），s3client 出口解码回原始形态。**只影响协议层**——记录文件的编码与它无关（写侧无条件 `url.QueryEscape`，读取侧无条件 `url.QueryUnescape`）。false=wire 不编码，含 `\x1f` 的 key 会让整页 XML 解析失败进 `list_failed.txt` |
| `repair_next_vid_marker_on_short_response` | bool | `false` | 否 | true=短响应触发时按 a/b/c 规则修复 `NextVersionIdMarker`。触发条件：`IsTruncated=true` 且本页条目数（Version+DeleteMarker+CommonPrefix）< `max_keys`——矛盾状态，常预示服务端翻页 quirk。三分支按 `NextVersionIdMarker` 内容分派：a. 非整数（`""` / `"null"` / 真实 version-id）不动；b. 整数 `0` 改写为 `"null"`（覆盖 CommonPrefix 作 NextKeyMarker 的情况——目录无版本概念，version-id 恒为 `0`/`null`）；c. 非 0 整数 → 用本页尾条目（解码态 key 最大者）的 VersionID 覆盖，前提是本页尾 key 与 `NextKeyMarker` 解码后一致，不一致不动。改写命中时 `list_failed.log` 打 Warn，`list_failed.txt` 记录的是改写后的值 |

本工具只读自己认识的字段，未识别字段（`is_check`、`multipart_*`、`backup_*`、`check_concurrency` 等）被 YAML 解析器忽略，不报错。`accounts` 是必填的，`chunked_check_tool` 的 `config.yaml` 里没有它，不能直接拿来用。

## 输出文件

**文件格式契约**：所有 `\x1f` 行文件里，server 字段（key / version_id / prefix / keyMarker / versionIdMarker）一律 `url.QueryEscape` 编码态落盘，**与 `encoding_type_url` 配置无关**（编码恰一次，发生在 Output 写入层）；读取侧（本工具 `-retry`、下游 cleanup 工具）一律先 `url.QueryUnescape` 解码（恰一次）再使用。工具生成值（bkt / lastModified）字符集安全，原样落盘。

每次运行一个目录，目录名是 `output_dir` 加时间戳。配置里的每个桶有自己的子目录，这个桶的文件都在里面：

```
out_20261214_103000/
├── run.log               # 整批的记录
├── ab/
│   ├── delete_markers.txt
│   ├── run.log
│   ├── list_failed.log
│   └── scan_status.txt
└── cd/
```

`scan_status.txt` 只有一个词，在这个桶这一轮的扫描正常结束时写入，写在结果文件全部写完之后：

- `ok`：扫完了，没有失败的列举请求。
- `failed`：扫完了，但有列举请求失败，失败的位置在同目录的 `list_failed.txt` 里。
- 文件不存在：这一轮没有正常扫完。可能是扫描前的检查没通过，也可能是扫描中途进程被打断，还可能是这个桶从来没有开启过多版本、被跳过了（见「查询多版本状态」）。

整批目录下的 `run.log` 每一行以时间开头。先是每个账户（`sk` 显示为 `***`），然后是每个桶的开始、查到的多版本状态和结束，最后是汇总，例如：

```
2026/12/14 10:30:00 === accounts ===
2026/12/14 10:30:00 account=0 ak=<AK> sk=*** buckets=[ab, cd]
2026/12/14 10:30:01 bucket=ab start
2026/12/14 10:30:01 bucket=ab versioning=Enabled
2026/12/14 10:35:20 bucket=ab done scanned=124134 versions=120000 common_prefixes=3456 delete_markers=678 list_failed=0 total_sec=842.37
2026/12/14 10:35:20 bucket=cd start
2026/12/14 10:35:21 bucket=cd not_scanned err=operation error S3: HeadBucket, https response error StatusCode: 404
2026/12/14 10:35:21 === batch summary ===
2026/12/14 10:35:21 account=0 ak=<AK> sk=*** buckets=[ab, cd]
2026/12/14 10:35:21 bucket=ab ok scanned=124134 versions=120000 common_prefixes=3456 delete_markers=678 list_failed=0 total_sec=842.37
2026/12/14 10:35:21 bucket=cd not_scanned err=operation error S3: HeadBucket, https response error StatusCode: 404
2026/12/14 10:35:21 buckets=2 ok=1 not_ok=1
```

每个桶扫完时，`done`（或者有列举请求失败时的 `failed`）那一行带着它自己汇总里的六个数字，和这个桶目录下 `run.log` 里 `=== summary ===` 那一块相同。最后的汇总按账户分组：先写一行账户（和运行开头的那一行相同），再写这个账户下面的每个桶，每个桶一行。扫描过的桶带着这六个数字，没扫成的桶（`not_scanned`）带着原因。所以只看整批目录下的 `run.log`，就能知道每个桶的结果。

进度行（`[progress] …`）不写进整批的 `run.log`：它们写到终端和这个桶自己目录下的 `run.log`。

**退出码**：全部的桶都是 `ok` 或 `no_versioning` 时是 0。只要有一个桶不是这两种，就是 1，并且报出有几个桶没扫完。检查桶时存储地址连不上，进程直接报错退出。

下面的文件都在桶的子目录里：

| 文件 | 内容 | 行格式 |
|---|---|---|
| `delete_markers.txt` | **结果文件**，全桶 delete marker | `bkt\x1f<key>\x1f<version_id>\x1f<lastModified>`（`\x1f` 分隔，key/version_id 为 URL 编码态） |
| `run.log` | 进程日志：stdout/stderr tee、配置快照（sk 掩码）、进度行、summary | 纯文本 |
| `list_failed.txt` | 列举失败的前缀+页级 marker（惰性创建：文件不存在=无失败） | `<prefix>\x1f<keyMarker>\x1f<versionIdMarker>`（三字段均为 URL 编码态）；空 marker=从第一页扫 |
| `list_failed.log` | 失败详情（slog text） | `bucket`/`prefix`/`http_code`/`s3_code`/`req_id`/`err` |

## 查询多版本状态

工具在扫描每个桶之前，先检查它能不能访问，再查询它的多版本状态。**从来没有开启过多版本的桶里不会有删除标记，工具会跳过它。** 查询结果都写在整批目录的 `run.log` 里，每个查过的桶一行：

```
2026/12/15 10:30:01 bucket=ab versioning=Enabled
2026/12/15 10:30:02 bucket=cd versioning=never_enabled
2026/12/15 10:30:03 bucket=ef versioning=Suspended
2026/12/15 10:30:04 bucket=gh versioning=unknown err=operation error S3: GetBucketVersioning, https response error StatusCode: 403
```

- **`Enabled`**（开启）和 **`Suspended`**（暂停）：照常扫描。暂停的桶里仍然有删除标记：开启期间留下的还在，暂停期间不带版本号删除对象也会产生新的。
- **`never_enabled`**（从来没有开启过）：跳过。这个桶不生成 `delete_markers.txt`，也不写 `scan_status.txt`。汇总里记为 `bucket=<桶名> no_versioning`，算作已完成，不影响退出码。
- **`unknown`**（查询失败）：这个桶不扫描。日志里写 `versioning=unknown`，并在这一行后面写明原因；汇总里记为 `not_scanned`，算作没完成，退出码是 1。之后的补扫会重新查询。失败的原因可能是查询超时（存储收下了连接却没有及时应答，等多久由 `response_header_timeout` 决定，默认不限）、密钥没有这项权限、存储返回了工具不认识的状态，或者存储返回的内容不是一个多版本配置（例如正文为空）。

用 `-resume-dir` 补扫时，被跳过的桶会被再查询一次。它没有 `scan_status.txt`，补扫把它当作上一轮没扫完。查询结果不变时它再次被跳过，不发起任何列举请求；如果这个桶后来开启了多版本，这一次就会扫描它。

密钥需要能查询桶的多版本状态（`GET /?versioning`）。没有这项权限时，这个桶不会被扫描：`run.log` 里写明原因，它被记为没扫成。

## 进度行格式

每处理 `progress_interval` 条（默认 5000）打一行到 stdout + `run.log`：

```
# mode 2（BFS）
[progress] worker=3 scanned=12345 versions=12000 markers=678 list_failed=0 (q=42) latency_avg_ms=42.5 latency_max_ms=210.0 heap=128.5MiB

# mode 1（单流）
[progress] worker=0 scanned=12345 versions=12000 markers=678 list_failed=0 latency_avg_ms=42.5 latency_max_ms=210.0 heap=128.5MiB
```

字段说明：

- `worker`：打出这条进度行的 worker 的编号，从 0 起。mode 2 有 `list_concurrency` 个 worker 同时扫描，编号是 0 到 `list_concurrency-1`；mode 1 只有一个 worker，恒为 `worker=0`
- `scanned` / `versions` / `markers` / `list_failed`：累计计数。`scanned = versions + delete_markers + common_prefixes`（mode 2 下行期主要是 common_prefix，叶子层主要是 version）；`versions` 仅普通版本（`<Version>` 标签，不含 delete marker）；`markers` 是 delete marker（`<DeleteMarker>` 标签）；两者按 XML 标签互斥，相加等于版本条目总数
- `q`（mode 2）：BFS 队列长度——待扫的 prefix 数。宽桶百万级 common prefix 下会涨到几十万，是剩余工作量，不是并发请求数
- `latency_avg_ms` / `latency_max_ms`：`ListObjectVersions` 在最近 `latency_window_sec` 秒窗口内的平均/最大时延（不是全局平均）
- `heap`：`runtime.MemStats.HeapInuse`（当前堆已分配含碎片，单位 MiB）。BFS 队列堆积是驻留内存，GC 回收不了——`heap` 涨到接近 OS / `GOMEMLIMIT` 上限时考虑按 Ctrl-C 停下，之后用 `-resume-dir <这一轮的目录>` 补扫没扫完的桶

**进度打印阈值**：worker 本地累积条目数（common_prefix + version 合计）每达到 `progress_interval` 时打一行。早期版本只算 version，10 层目录 + 1 个对象的桶在下行期长达数小时无 progress，现在把 common_prefix 也算进去避免静默。


**行分隔符 `\x1f`**（ASCII Unit Separator，控制字符）：S3 key 规范上允许 `|`，实务里偶有出现；`\x1f` 是控制字符，key 中基本不出现，撞概率比 `|` 低一两个数量级。另有第二重保证：server 字段统一 URL 编码落盘，`\x1f`/`\n`/`\r` 编码为 `%1F`/`%0A`/`%0D`，撕裂类字符根本进不了文件。`\x1f` 在终端不可见，查看用：

```bash
awk -F'\x1f' '{print $1, $2, $3}' delete_markers.txt
# 或
less delete_markers.txt   # 看着字段黏在一起，但数据完整
```

**version_id 可能是字面量 `"null"`**（旧版本对象，S3 开版本控制之前写入的）；下游删除工具必须**原样透传**，不要当空值处理（`"null"` URL 编码恒等，不需要特殊处理）。

## 两种 mode 详解

### mode 1：单并发多版本列举（`list_type: 1`）

单个 goroutine 调 `ListObjectVersions(Prefix: bucket, Recursive: true)`，AWS SDK 把 `<Version>` / `<DeleteMarker>` 解析到独立 slice，逐条过滤 `IsDeleteMarker == true` 写结果文件。

- 适合小桶或调试
- 无并发，大桶会慢
- 流中断直接返回 error（单流，失败即终止）

### mode 2：基于 delimiter 并发多版本列举（`list_type: 2`，默认推荐）

广度优先扫描（BFS）：

1. 队列种子 = `-prefix` 值（默认空串=全桶）
2. `list_concurrency` 个 worker 从队列取前缀
3. 每个前缀列举时带 `/` delimiter，流里得到两类条目：
   - 该前缀直接子 key 的所有版本（含 delete marker）
   - 更深一层的公共前缀（common prefix，形如 `photos/2024/`），入队继续扫
4. 终止：队列空 + 所有 in-flight 前缀处理完

- 适合大桶并发扫描
- 单前缀失败只记录不终止（写 `list_failed.txt` + `list_failed.log`），其他前缀继续扫
- 已扫出的 marker 保留，没扫到的位置用 `-resume-dir` 补扫

## 失败处理

**一个桶出问题，不影响其他桶。工具不自己重试**，什么时候补由使用者决定：

- **扫描前的检查没通过**（密钥写错、桶名写错等，存储回了 403 或 404）：这个桶什么都没扫。整批的 `run.log` 里记为 `not_scanned` 并写明原因，接着扫下一个桶。它没有 `scan_status.txt`。
- **扫描途中有列举请求失败**（HTTP 5xx、传输层错误）：失败的位置记入这个桶的 `list_failed.txt`（一行是一个失败的位置）和 `list_failed.log`（详情含 HTTP code、S3 error code、req_id），其他位置继续扫，已经扫到的删除标记保留。这个桶的 `scan_status.txt` 是 `failed`。mode 1（单线程）遇到第一个失败就停下这个桶，结果同样是 `failed`。
- **检查桶时存储地址连不上**（没有得到任何应答）：每个桶都会这样，所以整批停止并报错。
- **列举没能开始**（例如 mode 1 下给了多个起点）：整批停止并报错。这个桶不写 `scan_status.txt`，它目录里的文件不动。
- **查询多版本状态失败**（超时、没有权限、返回的内容不对等）：这个桶不扫描，记为没扫成并在日志里写明原因，接着扫下一个桶。
- **结果文件写不进去**（例如磁盘满了）：整批停止并报错，这个桶不会记为 `ok`。`scan_status.txt` 是在结果文件写到磁盘之后才写的，它写的是 `ok` 就说明结果文件是完整的。
- **进程被 Ctrl-C 或 kill -9 终止**：正在扫的那个桶没有 `scan_status.txt`，已经扫完的桶不受影响。已经写进结果文件的记录以整条为单位保留，丢的是最后几秒内的记录。

**旧结果的处理**：

- 不带 `-retry`、也不带 `-resume-dir` 运行时，每个桶都从头扫。扫描之前会删掉这个桶目录里上一轮的 `delete_markers.txt`、`list_failed.txt` 和 `scan_status.txt`，所以结果文件里只有这一轮扫到的内容。用时间戳目录时每次运行都是新目录，删不到旧东西。
- 带 `-retry` 的运行是接着扫，不删旧结果。补到的删除标记写到哪里，见「`-retry`：只补一个桶」。

## 已知限制

- **key 含 `\n` / `\r` / `\x1f`** 直接统一编码进 `delete_markers.txt`（URL 编码后落盘，行结构不会被撕裂）
- **kill -9** 丢掉最后几秒内扫到的记录，没有提示：正在扫的那个桶不会有 `scan_status.txt`，整批的汇总也不会打出来。用 `-resume-dir` 补扫；每个桶的 `scan_status.txt` 是 `ok` 就说明扫完了
- **mode 1 无并发**，大桶会慢——这正是该模式的语义
- **同一秒内启动两次**（`output_dir_timestamp: true`）：两次运行会用同一个带时间戳的目录，后一次从头扫描每个桶时，会先删掉前一次写的结果。不要同时启动两次
- **version_id 可能是字面量 `"null"`**（旧版本对象）；下游透传不要当空值
- **`versions` 在 mode 2 对"以 / 结尾的目录 key"少统计**——已知偏差，不修。自研 S3 有 quirk：`delimiter=/` 列举时以 / 结尾的 key（如 `97-abc-0/`）被折叠到 CommonPrefixes，但 `prefix=97-abc-0/` + `delimiter=/` 再列举时不返回该 key 本身作为 Version。mode 2 的 BFS re-list 踩在这个 quirk 上，目录 key 本身的 Version 计数被丢；mode 1 走 recursive 不分 shard，无此问题。`scanned = versions + delete_markers + common_prefixes` 也因此有同向偏差。
  - **delete_markers.txt 完整正确**，不受影响——`<DeleteMarker>` 是独立 XML 标签，不走 CommonPrefix 路径。`versions` 只是诊断指标，不是产出。
  - **不修的原因**：修复需 CommonPrefix re-list 改用 recursive，会失去 shard 内部多级细分（并发度下降）。诊断指标偏差不值得牺牲并发。两个模式统计值有差异时以 mode 1 为准，或只看 delete_markers.txt 完整性。

## 约束

- **endpoint 是纯 `host:port`**（如 `10.0.0.1:9000`），**不带 scheme**——scheme 由 config 的 `scheme` 字段（http/https）单一决定，endpoint 不允许自带 scheme 覆盖
- **scheme 只能是 `http` 或 `https`**，其他值启动即报错
- **`list_type` 必须显式配置**（1 或 2），不给默认值——模式选择是正确性关键
- **op_concurrency / list_concurrency** 默认 8，最小 1，0 取默认，负数报错
- **工具不自己重试**：没扫完的桶用 `-resume-dir` 补扫，每个桶的 `scan_status.txt` 是 `ok` 就说明扫完了
- **不做单个桶的断点续传**：工具不记录一个桶内部扫到了哪里，扫描途中被打断的桶在补扫时从头扫

## 相关文档

- 设计文档：`docs/superpowers/specs/2026-11-12-delete-marker-list-tool-design.md`
- 实现计划：`docs/superpowers/plans/2026-11-12-delete-marker-list-tool.md`
- AGENTS.md：`AGENTS.md`（设计约束、不变量、遗留任务）
- chunked_check_tool（约定参考）：`../chunked_check_tool/`
