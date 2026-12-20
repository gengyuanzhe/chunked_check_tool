### 背景

我开发了一个S3存储系统，这个存储系统由于无法正确识别 `X-Amz-Content-Sha256` 这个header，导致对于aws-chunked类型的请求，没有解析请求body体里 `length; chunk-signature=xxxx`/ `x-amz-checksum-**` / `x-amz-trailer-signature` 等格式，把整个内容写入到body体里，存储到系统中。


### 需求

现在我需要编写一个go语言的工具，能够并发地列举+检查对象，把结果分类输出到不同文件里。

- 输入: 命令参数 `-c <config.yaml> [-bkt <bucket>] [-prefix <p>]`（并发度从配置文件读，不再是命令行参数）。2026-12-19 起配置里写多个账户（`accounts`，每项 `ak`、`sk`、`buckets`），一次扫描运行按配置的顺序逐个桶处理，每个桶的结果在运行目录下以桶名命名的子目录里；没做完的桶用 `-resume-dir <运行目录>` 补完，见 `docs/superpowers/specs/2026-12-19-batch-accounts-design.md`。2026-12-20 起备份也按桶做：`-c config.yaml -backup-dir <扫描运行目录>` 开始一次备份运行，工具把扫描运行查出的损坏对象按桶合并成清单，逐个桶中转到各自的备份桶（配置里的 `backup_buckets`），没做完的用 `-resume-dir <备份运行目录>` 补完，见 `docs/superpowers/specs/2026-12-19-batch-backup-design.md`
- 输出: 把损坏的普通对象、多段对象、列举失败、校验失败分别写入到不同文件中；可选地记录正常对象；统计信息（计时+计数）随进度行 + `=== summary ===` 写入 `run.log` 末尾

**校验逻辑：**

仅对普通对象进行强制校验；多段对象可选分段校验。ETag 来自 list 响应（统一来源，**不从 Range GET response header 取**），根据 ETag 判断是普通对象还是多段：

- 如果是多段对象：
  - 若 `multipart_check_mode=1`：LIST 带 `internal-list-mp-offset: true` header 取真实 part 边界，对每个 part offset `[off_i, off_i+128]` 做 Range GET 匹配 `;chunk-signature=`；解析不出 offsets 的对象回落 `list_parse_failed.txt`。
  - 否则（`multipart_check_mode=0`）直接写入 `<ownerID>/mp.txt`（key 和 ETag `<md5>-<分段数>`，不带 offsets），**不做 Range GET**。
- 如果是普通对象，通过 Range GET 读前 128 字节，检查是否以 `length;chunk-signature=xxx\n` 格式开头；命中则视为损坏，写入 `<ownerID>/corrupted_objects.txt`。

**ETag 区分（严格）**

- 普通对象 ETag：`^[0-9a-f]{32}$`（32 位小写 MD5 hex）
- 多段对象 ETag：`<32 char>-N`（N 为段数）

**判定原则**：只有 `^[0-9a-f]{32}$` 算普通对象，**任何其他格式（`<hex>-N`、大写、长度不对、空值）一律按多段处理**。绝不把多段误判为普通对象，宁可多段多计。

**多段输出格式**

所有结果 .txt 文件（包括 `mp.txt`）每行 `bucket\x1f<escaped-key>\x1f<etag>`（`\x1f` 分隔，key 和 ETag 按 S3 `encoding-type=url` 的编码规则转义）：第三个字段是对象的 ETag，普通对象是它的 MD5，多段对象是 `<md5>-<partcnt>`（2026-11-30 起要求）。做过分段检查的多段对象（`corrupted_mp.txt`、`ok_mp.txt`、`mp_check_failed.txt`）在 ETag 后面再跟各段的 offsets。处理文件（`list_failed.txt`/`check_failed.txt`/`mp_check_failed.txt`）同样用 `\x1f` 分隔，只存 key/prefix/ETag（错误原因在对应 .log 里，.log 已含 bucket 字段）。

**列举模式**

一种列举方式，需要保证列举的并发上限。

**递归 BFS delimiter**：队列预置根 prefix。每个 list worker 取一个 prefix，带 delimiter 列举：对象发到 objCh，新 `CommonPrefixes` 回队列。用 atomic 计数器跟踪待处理任务，归零时关闭 objCh。

列举出的结果放到 objCh（有界 channel）里，再用另外一组并发线程来进行校验。背压链：输出 channel 满 → writer 阻塞 → checker 阻塞 → objCh 满 → list worker 阻塞 → 整体自调节。

**配置文件** (`config.yaml`) 包含如下信息：

```yaml
endpoints:              # ip:port 列表，至少 1 个
  - 10.0.0.1:9000
  - 10.0.0.2:9000
scheme: http            # http 或 https（https 时忽略证书校验）；默认 http
accounts:
  - ak: <access-key>
    sk: <secret-key>
    buckets: [bucket1, bucket2]
list_concurrency: 8     # 列举并发度
check_concurrency: 16   # 校验并发度
output_dir: ./out       # 默认当前目录
backup_output_dir: ./backup_out   # 备份的输出目录（-backup-file、-resume-backup、-backup-dir 必填）
backup_buckets:                   # 源桶名: 备份桶名，每个源桶配自己的备份桶
  bucket1: bucket1_backup
  bucket2: bucket2_backup
is_success_log: false   # 是否记录正常普通对象
multipart_check_mode: 0   # 多段检查模式：0=关闭 1=offset 检查
is_multipart_success_log: false  # 是否记录干净的多段对象
progress_interval_sec: 10  # 进度行间隔（秒，默认 10）
inflight_threshold_sec: 10  # 一个请求发出多少秒还没返回就点名它的 worker（默认 10）
```

`is_check=false` 时只统计不校验，**不写任何对象文件**，仅写 `list_failed.txt` + `list_failed.log`。run.log 是进程运行日志，无条件写入，与 `is_check` 无关。

**输出文件**（全部 append 模式，支持断点续跑）：

**结果文件**（按 OwnerID 分目录，路径 `<output_dir>/<ownerID>/<filename>`；OwnerID 为空时落到 `_unknown/`）：

| 文件 | 内容 | 何时写 |
|---|---|---|
| `corrupted_objects.txt` | 损坏的普通对象 key + ETag | Range GET 命中 chunk-signature（`is_check=true`） |
| `mp.txt` | 多段对象 key + ETag（`<md5>-<partcnt>`，无 offsets） | `multipart_check_mode=0` 时所有多段对象 |
| `corrupted_mp.txt` | 损坏的多段对象 key + ETag + offsets | `multipart_check_mode=1` 时分段检查命中 |
| `ok_mp.txt` | 干净的多段对象 key + ETag + offsets | `multipart_check_mode=1` 且 `is_multipart_success_log=true` |
| `ok_objects.txt` | 正常普通对象 key + ETag | `is_success_log=true` |

**处理文件**（全局，根目录 `<output_dir>/<filename>`）：

| 文件 | 内容 |
|---|---|
| `list_failed.txt` | 列举失败的 prefix（仅 prefix） |
| `list_failed.log` | 列举失败的结构化错误信息（slog text，含 req_id/http_code/s3_code/err） |
| `check_failed.txt` | 校验失败的普通对象 key + ETag |
| `check_failed.log` | 校验失败的结构化错误信息（slog text，含 req_id/http_code/s3_code/err） |
| `mp_check_failed.txt` | 多段分段检查失败的对象 key + ETag + offsets |
| `mp_check_failed.log` | 多段分段检查失败的结构化错误信息（slog text，含 req_id/http_code/s3_code/err） |

计时与计数随进度行 + `=== summary ===` 写入 `run.log`。

`.txt` 与对应 `.log` 通过对象名/prefix 关联：`.txt` 只存 key/prefix（和 ETag）作关联键，错误原因在 `.log` 里。`.log` 字段顺序：`time level msg req_id key/prefix http_code s3_code err`（slog text handler，key=value 形式）。

**统计**需要包含：`list_all`（对象总数=list_obj+list_mp，与程序执行总耗时同一行）、`list_obj`（列举的普通对象数）、`list_mp`（列举的多段对象数）、`ok_obj`（干净普通对象）、`corrupt_obj`（损坏普通对象）、`ok_mp`（干净多段，**仅** `multipart_check_mode!=0` 时通过分段检查的才算，mode=0 时为 0——未校验不能谎称干净）、`corrupt_mp`（损坏多段）、list 总次数、list 平均耗时、list 总耗时、get 总次数、get 平均耗时、get 总耗时、`list_failed` 数、`check_failed` 数（普通对象 RangeGet 失败）、`mp_check_failed` 数。

### 其他：

1. **worker 绑定节点与慢速模式**：启动时各 worker 轮询绑定一个 endpoint（`endpoints[i % N]`），一旦确定，worker 发送请求的节点保持固定。请求失败**不重试**，照常记 `list_failed`/`check_failed`/`backup_failed`，不阻塞流程（普通 S3 业务错误 404 一样记失败文件）。同一个 worker 连续失败 `failure_threshold` 次（只有节点出故障才算失败：请求没有拿到应答，或者应答是 5xx；404、403 这类 4xx 不算，照常记失败文件）进入**慢速模式**：两次请求之间先等 `slow_mode_interval_sec` 秒，节点应答过一次（成功或任何 4xx）就恢复正常速度；不发请求就落定的对象（空对象、没有分段边界的多段对象）既不算失败、也不结束慢速模式，上一项是这类对象时下一项之前也不等。节点的隔离状态显示在进度行上（`nodes_ok=<正常数>/<总数>`，不写地址）；节点被隔离、恢复时 run.log 各记一行，带节点地址。
2. **统计 list 的时延和程序运行的总时延**（见上方统计字段）。
3. **列举/校验失败分流**：列举失败和校验失败**分别**写入 `list_failed.txt` 和 `check_failed.txt`，支持后续另行处理。checker goroutine 绝不因错误退出（否则 `objCh` 无人消费、list worker 永久阻塞）。
4. **进度打印**：stdout 每 `progress_interval_sec` 秒打印一行进度（默认 10 秒），由一个独立的定时器打，与 worker 数量、处理速度无关——打多勤只由这个间隔决定。行里带上一个间隔以来的速率（`rate=N/s`）、每类 worker 的活跃数（`check_active=忙/总` 这样，「忙」= 手上有活，其余在等任务）和两处排队的长度（`q=pfx:N obj:N`：等列举的目录数、等检查的对象数；结果文件自己的写盘缓冲不报）；有 worker 的一个请求发出超过 `inflight_threshold_sec`（默认 10 秒）还没返回时，紧跟一行 `inflight:` 点名。**以性能优先**：worker 在热路径上只做两次 atomic store（取到活时、做完时），没有锁、没有分配。（2026-12-02 之前是每个 worker 每处理 `progress_interval` 个对象打一行，输出量随并发和速度线性增长。）
5. **S3 客户端**：用 `github.com/aws/aws-sdk-go-v2`（AWS SDK v2，path-style 寻址）。不用 minio-go：它在客户端按 3–63 字符的规则拒绝私有存储接受的短桶名。配置文件里指定 `scheme`（http/https，https 时 `InsecureSkipVerify=true` 忽略证书）。
6. **性能优先但保持可读性**：关注长连接复用（aws SDK 的 `http.Transport` 自带连接池，不要自建）、文件写入性能（`bufio.Writer` 包裹）、合理的 channel 容量、避免每对象分配。但**不要为了性能把代码变得过于复杂**——如果要写一段很复杂难读的代码（如手写内存池、unsafe、复杂 lock-free 结构），**需要提前向我请求确认**，不要直接写。可读性 > 微优化。
7. **启动配置打印 + run.log**：进程启动后把所有配置项（ak/sk 屏蔽为 `***`）和 CLI 参数（bucket/prefix）打印到 stdout；同时 stdout 与 stderr 都 tee 到 `<output_dir>/run.log`（append 模式，支持断点续跑）。进度行、节点隔离和恢复的记录、最终 summary 都进 run.log，方便事后排查。
8. **结果文件行格式**：所有结果/处理文件统一用 `\x1f`（ASCII Unit Separator）作字段分隔，server 字段（key/prefix/marker/ETag）按 S3 `encoding-type=url` 的编码规则转义（字母、数字和 `- _ . / *` 原样，空格 `+`，其余 `%XX`；与 wire 上的名字、`aws s3api list-objects --encoding-type url` 打印的名字逐字节相同）。per-owner 结果文件（`corrupted_objects.txt`/`mp.txt`/`corrupted_mp.txt`/`ok_mp.txt`/`ok_objects.txt`）每行 `bucket\x1f<escaped-key>\x1f<escaped-etag>`（第三个字段是对象的 ETag：普通对象 `<md5>`，多段对象 `<md5>-<partcnt>`）（bucket 来自 CLI 不转义）；处理文件（`list_failed`/`check_failed`/`mp_check_failed` 的 .txt）同样用 `\x1f` 分隔，只存 key/prefix/ETag；.log 已含 `bucket` 字段。`corrupted_mp.txt` 在 mode=1/文件输入模式带真实 offsets（`bkt\x1fkey\x1f<md5>-<partcnt>\x1foff0\x1f...`）。
