# chunked_check_tool

并发列举并校验 S3 对象，识别因 `aws-chunked` 编码未被正确解析而产生的损坏对象。

## 作用

处理未正确解析 `X-Amz-Content-Sha256` header，把 `aws-chunked` PUT 请求的 `length;chunk-signature=…` / `x-amz-checksum-**` / `x-amz-trailer-signature` 等格式化内容当作原始 body 写入存储。本工具遍历整个桶，把损坏的普通对象、损坏的多段对象、列举失败、校验失败分别写入不同文件。

配置里可以写多个账户，每个账户有自己的密钥和若干个桶。一次扫描运行按配置里的顺序逐个桶处理，每个桶的结果放在运行目录下以桶名命名的子目录里；没做完的桶用一条命令 `-resume-dir` 补完（见「多个桶的扫描与补完」）。扫描查出的损坏对象用 `-backup-dir` 按桶备份，没做完的也是用 `-resume-dir` 补完（见「多个桶的备份与补完」）。

## 编译

```bash
# 当前平台（macOS）
go build -o chunked_check_tool .

# Linux amd64（交叉编译，目标机不需要 Go）
GOOS=linux GOARCH=amd64 go build -o chunked_check_amd64 .

# Linux arm64
GOOS=linux GOARCH=arm64 go build -o chunked_check_arm64 .
```

生成的二进制可直接 scp 到 Linux 服务器运行，不需要目标机安装 Go 或任何运行时依赖（静态编译）。

## 运行命令

```bash
# 扫描配置里的所有桶；只扫描其中一个时加 -bkt
./chunked_check_tool -c config.yaml
./chunked_check_tool -c config.yaml -bkt mybucket
./chunked_check_tool -c config.yaml -bkt mybucket -prefix data/2026/

# -list-file、-check-file、-backup-file、-resume-list、-resume-check、-resume-backup 这六个参数各处理一个桶，必须带 -bkt，结果直接写在 output_dir（备份是 backup_output_dir）下
./chunked_check_tool -c config.yaml -bkt mybucket -list-file <list_failed.txt>  # 把上一轮 list_failed.txt 里失败的页重新列一遍
./chunked_check_tool -c config.yaml -bkt mybucket -check-file retry.txt   # 重查失败对象（check_failed/mp_check_failed/mismatch 的统一重试入口）
./chunked_check_tool -c config.yaml -bkt mybucket -backup-file list.txt  # 损坏对象备份，不探测损坏，中转并带上源对象的元数据（见 ## backup-file 模式）
# 开始一次备份运行，输入是扫描运行的目录：不带 -bkt 时备份所有桶，带了只备份这一个桶
./chunked_check_tool -c config.yaml -backup-dir out_<时间戳>
./chunked_check_tool -c config.yaml -bkt mybucket -resume-list <目录>  # 只接着扫这一个桶：<目录> 里有它的 list_checkpoint.txt（见「停止与断点续传」）
# 补完一次扫描运行，每个没做完的桶接着扫、重试失败的部分，或者从头扫：不带 -bkt 时补完所有没做完的桶，带了只补这一个桶，重复执行到退出码为 0（见「多个桶的扫描与补完」）
./chunked_check_tool -c config.yaml -resume-dir out_<时间戳>
# 补完一次备份运行，被杀的桶接着做、失败的重试：不带 -bkt 时补完所有没做完的桶，带了只补这一个桶，重复执行到退出码为 0（见「多个桶的备份与补完」）
./chunked_check_tool -c config.yaml -resume-dir backup_<时间戳>
./chunked_check_tool -c config.yaml -bkt mybucket -resume-check <out_<时间戳>>  # check-file 被中断后，从那一轮结果目录的 checkpoint 接着检查（见「check-file 被中断后的续跑」）
./chunked_check_tool -c config.yaml -bkt mybucket -resume-backup <backup_out_<时间戳>>  # 备份被中断后，从那一轮结果目录的 checkpoint 接着备份（见「备份被中断后的续跑」）
```

## 命令参数

| flag | 必填 | 说明                                                               |
|---|---|--------------------------------------------------------------------|
| `-c` | 是 | 配置文件路径                                                       |
| `-bkt` | 否 | 桶名。给了就只处理这一个桶，它要在配置的 `accounts` 里；不给就处理所有桶。下面六个各处理一个桶的参数必须和它一起用 |
| `-prefix` | 否 | 列举前缀，默认空（整个桶）                                         |
| `-list-file` | 否 | 断点续跑文件路径（通常是上一轮的 `list_failed.txt`）；与其他文件 flag 互斥。每行格式 `prefix\x1f<marker>`（第一页失败时为单字段 `prefix`），工具按 `(prefix, marker)` 重新 seed 进 BFS 队列，从失败那一页的 marker 续页，避免重复枚举已成功的前几页 |
| `-check-file` | 否 | 重查文件路径；mixed 格式（`bkt\x1fkey\x1f<etag>` 普通行 / `bkt\x1fkey\x1f<md5>-<partcnt>\x1foff...` 多段行），即 check_failed.txt + mp_check_failed.txt + mismatch.txt 的统一重试载体；需 `is_check=true`。运行时在结果目录里留下清单副本和 checkpoint，被杀后可用 `-resume-check` 续跑（见 `## check-file 模式`） |
| `-backup-file` | 否 | 备份列表文件路径（mixed 格式）；HEAD 之后先比 ETag + 读标签和访问权限 + 中转 + ETag 终验 + 写访问权限，**不探测损坏**；备份对象带上源对象的元数据；`-bkt` 那个桶要在配置的 `backup_buckets` 里有备份桶（见 `## backup-file 模式`） |
| `-backup-dir` | 否 | 开始一次备份运行：一次扫描运行的输出目录，每个桶要备份的行从它自己的子目录里来，清单全部合并好之后按配置的顺序逐个桶备份。可以和 `-bkt` 一起用，只备份这一个桶。与其他指定文件或目录的参数互斥，不能和 `-prefix` 一起用（前缀只对扫描有意义）。需配置 `backup_output_dir`（见「多个桶的备份与补完」） |
| `-resume-list` | 否 | 只接着扫 `-bkt` 指定的这一个桶：目录里有它的 `list_checkpoint.txt`（一次扫描运行里是 `<运行目录>/<桶名>`）。结果写进 `output_dir`，所以要接着写进同一个目录时把 `output_dir` 设成它、`output_dir_timestamp` 设成 false。与其他文件 flag 互斥，`-prefix` 必须为空（快照就是扫描范围）。更常用的做法是对整个运行目录用 `-resume-dir`。工具把那一轮没做完的目录重新放进队列：在途的从游标续列，其余的从头列。见下文「停止与断点续传」 |
| `-resume-dir` | 否 | 补完一次扫描运行或一次备份运行：那次运行的输出目录。扫描运行是不带这些参数启动的运行，或者之前用这个参数补过的运行：每个没做完的桶会接着扫、重试失败的部分，或者从头扫。备份运行是用 `-backup-dir` 启动的运行：每个没做完的桶从行号接着备份，或者把失败的行重试一轮。工具按目录里 `run.log` 的内容分辨是哪一种运行。结果写回这个目录。与其他指定文件或目录的参数互斥，不能和 `-prefix` 一起用（前缀记在运行目录的 `prefix.txt` 里）。可以和 `-bkt` 一起用，只补这一个桶。重复执行到退出码为 0（见「多个桶的扫描与补完」「多个桶的备份与补完」） |
| `-resume-check` | 否 | 续跑被中断的 check-file 运行：上一轮 `-check-file` 或 `-resume-check` 运行的结果目录。工具从那一轮 checkpoint 之后的那一行接着检查；与其他文件 flag 互斥，需 `is_check=true`（见「check-file 被中断后的续跑」） |
| `-resume-backup` | 否 | 续跑被中断的备份：上一轮 `-backup-file` 或 `-resume-backup` 运行的结果目录。工具从那一轮 checkpoint 之后的那一行接着备份；与其他文件 flag 互斥。需配置 `backup_output_dir`，`-bkt` 那个桶要在 `backup_buckets` 里有备份桶（见「备份被中断后的续跑」） |

> `-list-file`、`-check-file`、`-backup-file`、`-resume-list`、`-resume-check`、`-resume-backup` 各处理一个桶，必须和 `-bkt` 一起用。

> **行分隔符**：工具内所有 `bkt|key|partcnt|off...` 形式的行格式都改用 ASCII Unit Separator `\x1f`（`<US>`）作字段分隔——S3 key 可合法包含 `|`，旧 pipe 分隔会把含 `|` 的 key 静默错切。Server 字段（key/prefix/marker/ETag）写入文件时按 S3 `encoding-type=url` 的编码规则转义（`escapeServerField`：字母、数字和 `- _ . / *` 原样，空格 `+`，其余 `%XX`），读取侧 `QueryUnescape`，含 `\x1f`、`%`、`+`、`/` 的 key 都能逐字节往返。owner 非空时为 `[a-z0-9]+`，不编不解。

> **每个对象行都带 ETag**（2026-11-30 起）：第三个字段是对象的 ETag，普通对象是它的 MD5，多段对象是 `<md5>-<partcnt>`（分段数在 ETag 里）；多段行在 ETag 后面是各段的 offsets。
>
>     bkt\x1fkey\x1f<md5>                                    # 普通对象
>     bkt\x1fkey\x1f<md5>-<partcnt>\x1foff0\x1foff1\x1f...   # 多段对象
>
> 行尾没有 ETag 的对象行是旧版本写的，新版本不读：喂给 `-check-file` / `-backup-file` 会进 `parse_failed.txt`。要处理旧文件，用旧版本的二进制。

## 配置

`config.yaml` 示例：

```yaml
endpoints:
  - 10.0.0.1:9000
  - 10.0.0.2:9000
scheme: http                        # http 或 https（后者忽略证书校验）
accounts:                          # 每个账户一组密钥和它的桶；写法和 delete_marker_list_tool 相同
  - ak: <access-key>
    sk: <secret-key>
    buckets: [bucket1, bucket2]
list_concurrency: 8                 # 列举并发度
check_concurrency: 16               # 检查并发度
output_dir: ./out                   # 输出目录
output_dir_timestamp: true         # true=output_dir 追加 _YYYYMMDD_HHMMSS 后缀（./out → ./out_20260908_175201）隔离每次运行; false=固定用 output_dir
is_success_log: false               # 是否记录正常普通对象到 <ownerID>/ok_objects.txt
max_keys: 1000                       # 每次 LIST 请求的最大键数（默认 1000，范围 1..1000）
encoding_type_url: true             # true=LIST 请求带 EncodingType=url，wire 上 server 字段 URL 编码（保护 XML 反序列化免受 \x1f 等非法控制字符撕裂）
debug_log: false                     # true=每次 LIST 请求打 req/resp/err 诊断行到 run.log（Debug 级）
latency_window_sec: 60               # 进度行上耗时字段（list_avg_ms/list_max_ms、get_avg_ms/get_max_ms）的周期秒数（默认 60，负值报错；周期越短越能反映当前批次的情况）
multipart_check_mode: 0             # 多段检查模式：0=关闭 1=offset 检查
is_multipart_success_log: false     # 是否记录干净的多段对象到 <ownerID>/ok_mp.txt
failure_threshold: 3                # 同一个 worker 连续失败多少次进入慢速模式（只有节点出故障才算失败：请求没有拿到应答或应答是 5xx；404、403 这类 4xx 不算；不配或 0 用默认 3，负值报错）
slow_mode_interval_sec: 60          # 慢速模式下两次请求之间至少隔多少秒；上一项没有发请求时下一项之前不等（不配或 0 用默认 60，负值报错）
dial_timeout: 10                    # 单次 TCP 建连超时秒数（黑洞 IP 默认 10s 兜底；不配或 0 用默认 10，负值报错）
response_header_timeout: 30          # 等服务端响应头超时秒数：LIST/HEAD/GET 共用的唯一超时，默认 30，0=不限时，负值报错
list_checkpoint_interval_sec: 1800 # journal 快照间隔秒数（扫描每隔这么久把所有未完成的目录整体重写一遍 list_checkpoint.txt 并 fsync；默认 1800，即 30 分钟，负值报错；间隔越小被杀后重做越少、写盘越多）
check_checkpoint_interval_sec: 60  # check-file 模式写 checkpoint 的间隔秒数（check-file 被中断后，-resume-check 最多重做一个间隔里处理的行；默认 60，负值报错）
backup_checkpoint_interval_sec: 60  # 备份模式写 checkpoint 的间隔秒数（备份被中断后，-resume-backup 最多重做一个间隔里处理的行；默认 60，负值报错）
progress_interval_sec: 10            # 进度行间隔（秒）：每隔这么久打一行进度，默认 10；负值报错
inflight_threshold_sec: 10           # 一个请求发出多少秒还没返回，就在进度行后面点名它的 worker；默认 10，负值报错
obj_ch_capacity: 0                  # lister→checker channel 容量；0=max(check_concurrency*4, 2000)
output_ch_capacity: 0               # output writer channel 容量；0=1024
backup_buckets:                     # 源桶名: 备份桶名，每个源桶配自己的备份桶；备份（-backup-file、-resume-backup、-backup-dir）必填
  bucket1: bucket1_backup
  bucket2: bucket2_backup
create_backup_bucket: false            # 备份桶不存在时是否自动创建，默认不创建
verify_backup_metadata: true         # 备份后是否读回核对备份对象的元数据，默认开
sigv4_collapse_spaces: true          # 签名时是否把请求头的值里连续的空格折成一个，默认开（存储关着验签开关时写 false）
sigv4_sign_content_headers: true     # 备份上传的六个标准内容头是否参与签名，默认开（存储验签会转码带非 ASCII 的值时写 false）
```

| 字段 | 默认 | 说明 |
|---|---|---|
| `endpoints` | 必填 | S3 节点 ip:port 列表，至少 1 个 |
| `scheme` | `http` | `http` 或 `https`（后者跳过 TLS 证书校验）。只接受这两个词，区分大小写，其他值启动报错 |
| `accounts` | 必填 | 账户列表，每项有 `ak`、`sk`（SigV4 静态凭证）和 `buckets`。处理一个桶时用它所属账户的密钥。启动时检查：至少一项；每项的 `ak`、`sk`、`buckets` 都填了；同一个桶名只出现一次；桶名不是 `.`、`..`，也不含 `/`、`\`（桶名会被当作目录名）。最外层的 `ak`、`sk` 已经去掉 |
| `list_concurrency` | `8` | 列举 worker 数 |
| `check_concurrency` | `16` | 校验 worker 数 |
| `output_dir` | `.` | 输出目录（自动创建） |
| `output_dir_timestamp` | `true` | `true` 时在目录名后追加 `<YYYYMMDD_HHMMSS>` 后缀（`./out` → `./out_20260908_175201`），每次运行互不混写；`false` 时固定使用 `output_dir` 原样路径。续跑不需要设成 `false`：`-resume-dir` 把结果写回运行自己的目录；`-resume-check`、`-resume-backup` 把上一轮的目录作为参数传入，这一轮的结果写进一个新的带时间戳的目录。只有想让各次执行的结果都留在同一个固定目录里时才设 `false`，例如用 `-resume-list` 接着写进同一个目录。同时作用于 `backup_output_dir` |
| `backup_output_dir` | （无） | 备份的输出目录（`-backup-file`、`-resume-backup` 和备份运行 `-backup-dir`），与 `output_dir` 分离避免 backup 结果与 list/check 结果混写。仅备份时必填，其他模式忽略；同样受 `output_dir_timestamp` 控制并共享同一时间戳成对生成。备份运行里每个桶的文件在它下面以桶名命名的子目录里（见「多个桶的备份与补完」） |
| `is_check` | `true` | `false` 时只列举不校验，不写对象文件，仅写 `list_failed.*` |
| `is_success_log` | `false` | 主扫描：`true` 时把正常普通对象 key 写入 `<ownerID>/ok_objects.txt`。`-check-file` 模式恒记录，不受此项控制 |
| `max_keys` | `1000` | 每次 LIST 请求的最大键数（不配时默认 1000；配了须在 1..1000 内，否则启动报错）。服务端单页响应上限决定分页粒度 |
| `encoding_type_url` | `false` | `true` 时 LIST 请求带 `EncodingType=url`，wire 上 server 字段（key/prefix/marker）URL 编码。保护 XML 反序列化免受 `\x1f` 等 XML 1.0 非法控制字符撕裂；wire 出口由工具统一 `QueryUnescape` 解码。NextMarker 出口解码回原始 key 形态回传（probe-verified minio 语义） |
| `debug_log` | `false` | `true` 时每次 LIST 请求打三行 Debug 级诊断（req/resp/err）到 run.log，记录 marker/req_id/next/truncated/nContents/nCP 等，便于追 marker 游标漂移与短响应 quirk |
| `latency_window_sec` | `60` | 进度行上耗时字段的周期长度（秒）：LIST 的 `list_avg_ms`/`list_max_ms` 和 GET 的 `get_avg_ms`/`get_max_ms` 都只统计这么长时间内返回的请求，每过一个周期清零重算，反映**当前批次**的情况。从运行开始累计的平均耗时不再记录（它会被早期 spike 稀释、掩盖当前批次问题）。0 与不配相同取默认 60，负值启动报错 |
| `multipart_check_mode` | `0` | 多段对象损坏检查模式：`0`=关闭（全部写 `mp.txt` 不检查）；`1`=offset 检查（LIST 带 `internal-list-mp-offset: true` header，服务端返回 `<md5>-<partcnt>-<off0>\|<off1>\|...` 格式 ETag（注：ETag 内部分隔符仍是 `\|`，由服务端生成），按真实 part 边界逐段检查；解析不出 offsets 的对象回落 `list_parse_failed.txt`，配套 `list_parse_failed.log` 记录完整 ETag） |
| `whole_object_probe_threshold` | `1024` | 小对象全读阈值（字节）。`0 < Size <= 该值` 时走快路径：单次 RangeGet 读全对象，1 请求覆盖段首+段尾两种损坏；超过该值走多探测：普通对象先读 head@0，head 以 chunk 长度行 `<hexlen>\r\n` 开头才再读 tail@Size-128（否则 1 请求即判干净）；多段每 part offset 一次 `[off_i, off_i+256]` 探测（N 请求，无 tail probe）。普通对象两种路径是同一条规则：开头是签名头，或者以 chunk 长度行开头且尾部有 trailer 标记，才算损坏。`0` 与不配相同取默认 1024；负值启动报错 |
| `chunk_sig_regex` | （内置） | 段首签名头的正则（Go regexp 语法）。不写或写空串用内置值 `^[0-9a-fA-F]{1,10};chunk-signature=[0-9a-fA-F*]{32,256}\r\n`（签名 32 到 256 个十六进制字符或 `*`，兼容 SigV4 和 SigV4a 两种分块签名）；编译不过启动报错。原样使用，不自动补 `^` |
| `trailer_regex` | （内置） | 对象尾 trailer 标记的正则（只对单次 PUT 生效）。不写或写空串用内置值 `0\r\nx-amz-checksum-[a-z0-9]+:[^\r\n]*\n?(?:\r\n){2,}$`（值后面可以有一个 `\n`，标记后面只可能再有 `\r\n`）；编译不过启动报错。原样使用，不自动补结尾锚 |
| `chunk_size_line_regex` | （内置） | chunk 长度行的正则，本身不算判据，只作 `trailer_regex` 的前提。不写或写空串用内置值 `^[0-9a-fA-F]+\r\n`；编译不过启动报错。原样使用 |
| `is_multipart_success_log` | `false` | 主扫描：`true` 时把干净的多段对象 key 写入 `<ownerID>/ok_mp.txt`。`-check-file` 模式恒记录，不受此项控制 |
| `failure_threshold` | `3` | 同一个 worker 连续失败多少次进入慢速模式：达到后每做下一项之前先等 `slow_mode_interval_sec` 秒，成功一次恢复正常速度。只有节点出故障才算失败：请求没有拿到应答（超时、连接不上）或应答是 5xx。4xx 不算（404 对象已经不在了、403 没有权限，照常写失败文件）——节点在应答，和一次成功一样把连续失败清零、结束慢速模式。不发请求就落定的对象（空对象、没有分段边界的多段对象）既不算失败、也不结束慢速模式，上一项是这类对象时下一项之前也不等。不配或 0 用默认 3，负值启动报错 |
| `slow_mode_interval_sec` | `60` | 慢速模式下两次请求之间至少隔多少秒（上一项没有发请求时，下一项之前不等）。不配或 0 用默认 60，负值、NaN、无穷大启动报错 |
| `dial_timeout` | `10` | 单次 TCP 建连超时（秒）：建连阶段（SYN→SYN-ACK→ACK）上限。`endpoints` 写的是域名时，域名解析也算在这一次建连里（Go 的 `net.Dialer.Timeout` 同时约束两者），解析慢的域名要把它调大。黑洞 IP（不路由、不回 RST）场景 OS 默认 SYN 重试要 ~75s（macOS）/ ~127s（Linux），默认 10s 兜底；不配或 0 取默认 10。负值启动报错。只控制建连阶段，不影响已建立连接上的请求/响应传输。TLS 握手另有固定的 10 秒上限（不可配置，`https` 时才用到） |
| `response_header_timeout` | `30` | 等服务端响应头超时（秒）：请求发出后等服务端响应头的上限，不含响应体传输。节点收下请求后不应答，过了这么久这次尝试就放弃。所有请求共用它，LIST、HEAD、GET 在代码里都没有别的超时。不配是 30；写 0 表示不限时；负值启动报错。SDK 对同一次请求会自己先尝试 3 次、每次到这个时间被切断，所以一次请求要到约 3 倍这个时间之后才报错（默认约 90 秒；报错原样返回给调用方，不换节点重试） |
| `list_checkpoint_interval_sec` | `1800` | journal 快照间隔（秒）：扫描每隔该值把扫描进度写一次 `list_checkpoint.txt`，被 kill -9 后最多重做一个间隔的进度。`list_checkpoint.txt` 是覆盖式快照，只有还没做完的目录；每份快照把所有未完成的目录整体重写一遍并 fsync。间隔越小重做越少、写盘越多；负值启动报错 |
| `check_checkpoint_interval_sec` | `60` | check-file 模式写 checkpoint 的间隔（秒）：每隔该值，先把结果文件写到磁盘，再把行号记进结果目录的 `check_checkpoint.txt`。check-file 运行被 kill -9 后，`-resume-check` 从这个行号之后接着检查，最多重做一个间隔里处理的行。0 与不配相同取默认 60，负值启动报错 |
| `backup_checkpoint_interval_sec` | `60` | 备份模式写 checkpoint 的间隔（秒）：每隔该值，先把结果文件写到磁盘，再把「清单里这个行号之前的行都已处理完」记进结果目录的 `backup_checkpoint.txt`。备份被 kill -9 后，`-resume-backup` 从这个行号之后接着备份，最多重做一个间隔里处理的行。间隔越短重做的越少；0 与不配相同取默认 60，负值启动报错 |
| `progress_interval_sec` | `10` | 进度行间隔（秒）：独立的定时器每隔这么久打一行进度，与 worker 数量、处理速度无关（见下方「进度行」）。0 与不配相同取默认 10，负值、NaN、无穷大启动报错。2026-12-02 之前叫 `progress_interval`（每个 worker 每处理多少个对象打一行）；旧配置里的那个键现在被忽略 |
| `inflight_threshold_sec` | `10` | 一个请求发出多少秒还没返回，进度行后面就点名它的 worker（`inflight:` 行，见「进度行」）。0 与不配相同取默认 10，负值、NaN、无穷大启动报错 |

### 进度行

运行期间，一个独立的定时器每隔 `progress_interval_sec`（默认 10 秒）往 stdout（和 run.log）打一行进度。打多勤只由这个间隔决定，与 worker 数量、处理速度无关。每行以打印它的时刻开头（本地时间，精确到秒），写法和 run.log 里其他日志行相同：

    2026/12/02 14:29:12 [progress] list_all=123456789 list_obj=123000000 list_mp=456789 ok_obj=122900000 corrupt_obj=1200 ok_mp=450000 corrupt_mp=300 list_failed=0 list_parse_failed=0 check_failed=0 mp_check_failed=0 list_calls=123457 list_avg_ms=8.00 list_max_ms=45.00 get_calls=12291200 get_avg_ms=3.20 get_max_ms=11.00 (rate=98765/s) check_active=14/16 list_active=8/8 nodes_ok=3/3 q=pfx:42 obj:128
      inflight: check-3 (28s) list-7 (12s)

- 行首的 `2026/12/02 14:29:12` 是打印这一行的时间（本地时间，精确到秒）。`inflight:` 行紧跟在它的进度行下面，属于同一时刻，不另带时间
- 启动时的配置快照（第一行 `2026/12/02 14:20:01 === config ===`）和结束时的汇总（第一行 `2026/12/02 14:29:12 === summary ===`）也是这样：时间在各自的第一行，后面的行属于同一时刻。run.log 是追加写的，续跑时几轮的内容连在一个文件里，靠这些时间分清哪一段属于哪一轮
- 前面的统计字段（耗时字段除外，见下一条）是该模式各项的**累计**总数；`-check-file` / `-backup-file` 模式换成 `read=` 和各自的结果计数
- `list_avg_ms`/`list_max_ms`（LIST 请求）和 `get_avg_ms`/`get_max_ms`（GET 请求）不是累计值：它们是当前周期内（`latency_window_sec`，默认 60 秒）已返回请求的平均耗时和最长耗时，单位毫秒，每过一个周期清零重算。周期内还没有请求返回时是 `0.00`。从运行开始累计的平均耗时和总耗时不记录，所有模式结束时的汇总里也只有请求次数（`list_calls`、`get_calls`），没有耗时。2026-12-02 之前 `list_avg_ms`、`get_avg_ms` 是从运行开始累计的平均值，LIST 的周期内耗时叫 `latency_avg_ms`/`latency_max_ms`；现在含义和名字都改了
- `(rate=N/s)`：上一行到这一行之间每秒处理了多少（桶模式数列举到的对象，文件输入模式数读入的行）
- `check_active=14/16`、`list_active=8/8`（backup 模式是 `backup_active`）：**手上有活**的 worker 数 / 总数。不算在内的 worker 是在等任务。`check_active=2/16` 就是 14 个 checker 在等——列举是瓶颈；`=16/16` 是全在干活
- `nodes_ok=2/3`：没有被隔离的节点数 / 配置里的节点总数。一个节点上有 worker 处在慢速模式（同一个 worker 连续失败 `failure_threshold` 次、两次请求之间先等 `slow_mode_interval_sec` 秒）就算被隔离；节点上最后一个慢速 worker 的一个请求被节点应答（成功或任何 4xx）时节点恢复——不发请求就落定的对象（空对象、没有分段边界的多段对象）不结束慢速模式，也不会让下一项多等一个间隔。四种运行模式都打这个字段，只打个数、不写节点地址；哪个节点被隔离了、什么时候恢复，看 run.log 里带地址的两行：`node <地址> isolated: worker <名字> failed <次数> times in a row (last error: <摘要>)` / `node <地址> recovered: worker <名字> succeeded`
- `q=pfx:42 obj:128`：排队的工作。`pfx` 是等列举的目录数，`obj` 是等检查的对象数（`-check-file` / `-backup-file` 没有目录队列，只有 `q=obj:N`）。各个结果文件自己的写盘缓冲不报
- `inflight:` 行只在有 worker 的**一个请求**发出超过 `inflight_threshold_sec`（默认 10 秒）还没返回时出现，点名是谁、多久了。正常的请求只要几毫秒，所以看到它基本就是那个节点不应答（节点不应答时，一次请求要到约 3 倍 `response_header_timeout` 才报错，默认配置下约 90 秒；配成 0 会一直卡着）。计时按请求各算各的：多段对象每段一个上传请求，这一段传完就清零、下一段重新计时。一个例外：backup 模式里大个的普通对象是一个 PUT 请求传完的，传多久点名多久，属正常
| `obj_ch_capacity` | `max(check_concurrency*4, 2000)` | lister→checker channel 容量；0 走默认 |
| `output_ch_capacity` | `1024` | output writer channel 容量（每个结果/处理文件一个 channel）；0 走默认 |
| `backup_buckets` | 空 | 源桶名到备份桶名的映射（`源桶名: 备份桶名`），每个源桶的对象写进它自己的备份桶；备份时必填。备份开始前检查整份映射：`accounts` 里的两个桶不能映射到同一个备份桶，备份桶不能是 `accounts` 里的桶；值为空的条目、源桶不在 `accounts` 里的条目不检查。`-bkt` 的桶在这里没有条目时，`-backup-file`、`-resume-backup` 启动时报用法错误，备份运行里这个桶记 `not_backed_up`（见「多个桶的备份与补完」）。配置里不再读 `backup_bucket` 这个键 |
| `create_backup_bucket` | `false` | 备份开始前，备份桶不存在时是否自动创建。开启后，每次备份开始之前（单桶的 `-backup-file`、`-resume-backup`，备份运行和它的补完）先检查每个要写入的备份桶：存储回答桶不存在（404）就创建它，用源桶所属账户的密钥，`run.log` 里记一行 `bucket=X backup bucket Y was not there and was created`。存储拒绝时整次备份停下，不写任何文件。`backup_buckets` 里没有备份桶的桶不创建，照旧记 `not_backed_up`。关闭时行为不变 |
| `verify_backup_metadata` | `true` | 备份一个对象时，写完访问权限之后是否把备份对象的八项内容信息、标签和访问权限读回来、和上传时带过去的值比（见「backup-file 模式」流程第 8 步）。默认开；写 `false` 关掉，这三次读都不发 |
| `sigv4_collapse_spaces` | `true` | 签名时是否把请求头的值里连续的空格折成一个。标准 S3 和存储的默认都是折叠；存储关着这个开关的节点上写 `false`，工具对带连续空格的值按不折叠重算签名（只改签名，请求头上的值不变）。标签和访问权限不受影响：标签的空格编码成 `%20`，访问权限在请求体里。不折叠的规则按存储的说法实现，只在按这个说法写的验签桩上验证过，存储上没有实测：写 `false` 之前先用一个带两个空格的元数据值在存储上试一次 |
| `sigv4_sign_content_headers` | `true` | 备份上传的六个标准内容头（`Content-Type`、`Cache-Control`、`Content-Disposition`、`Content-Encoding`、`Content-Language`、`Expires`）是否参与签名。写 `false` 时它们照旧发到请求上，只是不进 SignedHeaders；`content-length` 和 `x-amz-*` 照旧签。私有存储验签时会把签名头的值做 ISO-8859-1 → UTF-8 转码，值里有非 ASCII 字节时和工具算的签名对不上（403 `SignatureDoesNotMatch`，这一行记 `stage=upload`），写 `false` 绕开。私有存储上没有实测：先拿一个小清单试，对象要带 `Content-Type`（AWS 文档对 `Content-Type` 是否必须进签名有两句互相矛盾的话）；开着这个开关时建议同时开着 `verify_backup_metadata`，读回核对是这六项唯一的内容检查 |

## check-file 模式

`-check-file <path>` 是 check 失败对象的统一重试入口（也是任意外部清单的检查入口）。输入是 **mixed 格式**（与 `-backup-file` 完全一致，按字段数自描述，字段分隔符 `\x1f`）：

    bkt\x1fkey\x1f<md5>                                          # 普通对象（结果文件的行格式）
    bkt\x1fkey\x1f<md5>\x1f<owner>                               # 普通对象，带 owner（check_failed.txt 的行格式）
    bkt\x1fkey\x1f<md5>-<partcnt>\x1foffset0\x1foffset1\x1f...   # 多段对象（corrupted_mp.txt 的行格式）
    bkt\x1fkey\x1f<md5>-<partcnt>\x1f<owner>\x1foffset0\x1f...   # 多段对象，带 owner（mp_check_failed.txt 的行格式）

owner 字段可以没有（结果文件的行就没有），有则不能为空；它只有数字和字母，不做转义。

典型输入 = 上一轮（或多轮）运行产出的 `check_failed.txt` + `mp_check_failed.txt` + `mismatch.txt` 的并集。

读入时检查每一行：普通行的 ETag 必须是 32 位小写 hex；多段行的 ETag 必须是 `<md5>-<partcnt>`，offsets 的个数必须等于 partcnt。不满足的行进 `parse_failed.txt`。所以 `mp.txt` 的行要先补上 offsets 才能喂进来。

行为 = **重新检查对象当前状态**：

- 每行先 HEAD 取对象现在的 ETag 和 Size，**第一件事是拿这个 ETag 和行里的比**（行里的 ETag 是写这一行时对象的，此后对象可能被改写）：
  - 一样：对象还是行写的那个，行里的 offsets 就是它的分段边界。普通对象按 head+tail 探测 → `corrupted_objects.txt` / `ok_objects.txt` / `check_failed.txt`；多段对象每个 offset 探测一次 → `corrupted_mp.txt`（带 offsets）/ `ok_mp.txt`（带 offsets）/ `mp_check_failed.txt`
  - 不一样：对象在写这一行之后被改写过，按它现在的样子处理，行里的 offsets 不再用。现在是普通对象 → 照常按普通对象检查；现在是多段对象 → 没有属于它的 offsets，写 `mp.txt` 不认干净（无边界无法逐段验证），要检查得重新拿分段边界。run.log 里记一行（`rewritten since its row was written`，带 key 和两个 ETag）
- HEAD 失败按**行声明的类型**分流：普通行 → `check_failed.txt`（`bkt\x1fkey\x1f<etag>\x1f<owner>`）；多段行 → `mp_check_failed.txt`（ETag、owner 和 offsets 都保留）——两个文件都可再喂回本模式循环重试
- 无 S3 LIST，无需配 `multipart_check_mode`（offsets 来自输入行）；结果写到行里 owner 字段指的目录下，行里没有 owner 的写到 `_unknown/`
- **成功和失败都记录**：`ok_objects.txt` / `ok_mp.txt` 恒写，不受 `is_success_log` / `is_multipart_success_log` 控制（两个开关只管主扫描），与失败文件、备份模式一致
- **输入文件读不出来时，进程以退出码 1 结束**：文件打不开时，复制清单那一步就失败，不检查任何对象、不打印汇总，只报错退出，错误信息带文件路径。读取中途出错（例如某一行超过 1 MiB 的长度上限）时，已读入的行照常处理、汇总照常打印，然后报错退出，错误信息带文件路径和出错的行号。坏行不属于这种情况：坏行写 `parse_failed.txt` 后继续
- 进度行 `[progress] read=X ok_obj=… corrupt_obj=… ok_mp=… corrupt_mp=… check_failed=… mp_check_failed=… get_calls=… get_avg_ms=… get_max_ms=… (rate=N/s) check_active=忙/总 nodes_ok=正常/总 q=obj:N`（每 `progress_interval_sec` 一行，见「进度行」）；汇总 `read: X` + `list_failed`（仅坏行）+ `get_calls` + `ok_obj/corrupt_obj/ok_mp/corrupt_mp/check_failed/mp_check_failed`

**收敛重试**：本模式自己也会产出更小的 `check_failed.txt` / `mp_check_failed.txt`（瞬时故障恢复后重试即可清零），循环喂回直到为空。对象在检查后被改写导致的 `mismatch.txt`（backup 模式产出）同样喂本模式重查。判断一轮是否做完，除了看失败文件，还要看退出码是 0：退出码 1 表示那一轮的输入没有读完或没能打开，失败文件为空也不算收敛。

**中断恢复**：本模式有 checkpoint，被中断后用 `-resume-check <被杀那一轮的结果目录>` 接着检查，见下方「check-file 被中断后的续跑」。

### check-file 被中断后的续跑（`-resume-check`）

`-check-file` 运行在它的结果目录（`output_dir`）里留下两样东西：

- `check_list.txt`：本轮的清单。`-check-file` 时是输入文件的副本；`-resume-check` 时是上一轮清单里没做完的部分。
- `check_checkpoint.txt`：一个行号，表示本轮清单从第 1 行到这一行都已处理完（检查成功、检查失败、坏行都算处理完）。每隔 `check_checkpoint_interval_sec`（默认 60 秒）写一次，全部做完后再写最后一次；每次都先把结果文件写到磁盘。

进程被 `kill -9` 或 OOM 杀掉后，指定被杀那一轮的结果目录：

```bash
# 被杀那一轮的结果目录：output_dir（output_dir_timestamp=true 时为 output_dir_<时间戳>）
./chunked_check_tool -c config.yaml -bkt <bucket> -resume-check <被杀那一轮的结果目录>
```

工具读出上一轮的 checkpoint，把上一轮清单里这个行号之后的行写成本轮的 `check_list.txt`，然后开始检查。续跑的这一轮自己也会留下清单和 checkpoint，再次被杀时把它的结果目录传给 `-resume-check` 即可。

- **checkpoint 之前的行不再处理。** 检查失败的行留在被杀的那一轮目录的 `check_failed.txt`（多段对象在 `mp_check_failed.txt`）里，续跑不会重试它们：每个被杀轮次的目录都要各自用 `-check-file <目录>/check_failed.txt` 重试一次。
- **checkpoint 之后已经处理过的行会再做一遍。** 结果不变。重复的量最多是一个间隔（`check_checkpoint_interval_sec`，默认 60 秒）里处理的行。
- **每写成功一次 checkpoint，`run.log` 里有一行** `check: checkpoint <结果目录>/check_checkpoint.txt: row N`。被杀之后看这种行的最后一行，就知道 checkpoint 到了第几行。
- **续跑之前确认上一轮的进程已经退出。** `output_dir_timestamp: false` 时，上一轮如果其实还在运行，它会在续跑这一轮换掉清单之后继续写自己的 checkpoint；之后再续跑就会跳过新清单里没处理过的行。
- **被杀那一轮的目录里没有 `check_list.txt`**、只有 `check_list.txt.tmp`：那一轮在复制完清单之前就被杀了。用原始清单重新运行 `-check-file`。
- **`check_checkpoint.txt` 的内容不是行号**（例如整机断电之后它成了空文件）：报错退出。删掉这个文件再续跑，会从清单的第 1 行重做，不会漏。

## backup-file 模式

`-backup-file <path>` 把输入列表里的对象**原样中转**到备份桶（客户端下载再上传，并做 ETag 终验）。备份桶是配置里 `backup_buckets` 为 `-bkt` 那个桶配的那个桶；多个桶一起备份见「多个桶的备份与补完」。输入文件每行格式（两种可混排，与 `-check-file` 相同，字段分隔符 `\x1f`）：

    bkt\x1fkey\x1f<md5>                                          # 普通对象（即上一轮 <ownerID>/corrupted_objects.txt 的行）
    bkt\x1fkey\x1f<md5>-<partcnt>\x1foffset0\x1foffset1\x1f...   # 多段对象（corrupted_mp.txt 的行，自带真实 part 边界）

**本模式不做损坏探测**：输入列表是检查阶段的产物（`corrupted_objects.txt` + `corrupted_mp.txt` 跨轮并集），对象是否损坏已在检查阶段判定，备份的职责是原样保存对象。普通行与多段行一视同仁直接中转。

备份对象除了字节，还带着源对象的元数据，分三类：

- **八项内容信息**：内容类型、缓存策略、下载时的文件名、内容编码、语言、缓存过期时间、自定义元数据（`x-amz-meta-*`）、网页跳转地址
- **标签**：上传时用请求头 `x-amz-tagging` 带上
- **访问权限**（ACL，一张写明哪个账户或哪类用户能对这个对象做什么的名单）：上传之后用 PutObjectAcl 把读到的名单原样写回

存储类型、对象锁、加密设置不带，备份对象用备份桶的默认设置。源对象的 `Content-Encoding` 里带 `aws-chunked` 这一项时，这一项不带到备份对象上：例，源对象是 `gzip,aws-chunked`，备份对象是 `gzip`；源对象只有 `aws-chunked`，备份对象就不带 `Content-Encoding` 这个头。不带 `aws-chunked` 的值原样带上，词之间的空格也保留。这个值说明当初那个请求是怎么发的，不是内容的编码方式，而备份上传发的是原始字节。

流程：

1. 把输入列表文件复制成本轮结果目录下的 `backup_list.txt`，再把它**流式**上传到备份桶的 `.backup_lists/<原名>_<YYYYMMDD_HHMMSS>.txt`（磁盘直读、不进内存——损坏清单可能有数 GB）。任一步失败都中止，不处理任何对象
2. 逐对象 HEAD，取对象现在的 ETag 和 Size，同时取八项内容信息，并看应答里有没有标签个数 `x-amz-tagging-count`
3. ETag 校验（mismatch）：HEAD 的 ETag 和行里的不一样 → 对象在写这一行之后被改写过，现在的不是检查判为损坏的那个。原始行写入 `mismatch.txt`，`mismatch.log` 记行里的 ETag、HEAD 的 ETag 和原因，不中转这个对象。类型对不上只是其中一种。**mismatch 行可喂 `-check-file` 重查当前状态**。这是对输入列表的校验，与第 6 步 ETag 终验失败（`backup_failed.txt`，stage=etag）是两回事
4. 读源对象的标签和访问权限：只在第 2 步看到 `x-amz-tagging-count` 时才读标签（应答里没有这个头就是没有标签，不读）；访问权限留下应答正文的原始字节，一个字节都不改。读不到标签或访问权限（或者访问权限的正文是空的）→ 原始行写入 `backup_failed.txt`，不上传这个对象
5. 中转 = 客户端下载再上传（非服务端 copy）：上传请求带着第 2 步读到的八项内容信息和第 4 步读到的标签，不带访问权限
   - 普通对象：整对象流式 GET → 单次 PUT，流式转发不缓冲
   - 多段对象：按行内 offsets 分段，第 i 段 = `[offset_i, offset_{i+1})`，末段到对象末尾；逐段流式 GET → UploadPart，最后 CompleteMultipartUpload；八项内容信息和标签写在创建分段上传的那个请求里
   - 目标 key 与源 key 相同，直接放备份桶根
6. ETag 终验：中转完成后比对目标 ETag 与 HEAD 源 ETag，不一致 → `backup_failed.txt`（坏副本保留在目标桶留证据）。多段对象按原始段边界重新分段上传，字节保真时目标 ETag 与源完全相同（`MD5(各段MD5)-N`），任一段损坏/截断都会被检出
7. 写访问权限：往备份对象发一次 PutObjectAcl，请求体是第 4 步留下的原始字节。失败 → 原始行写入 `backup_failed.txt`（字节已经在备份桶里，这个对象的访问权限是默认值）
8. 读回核对（`verify_backup_metadata`，默认开）：用绑在备份桶上的客户端把备份对象读回来比——HEAD 一次；第 2 步看到标签个数时 `GET ?tagging` 一次；`GET ?acl` 一次。八项内容信息里上传时非空的七项备份对象上必须相同（上传时为空的项不比，存储补的默认值不算错），内容编码和上传时的值比（去掉 `aws-chunked` 之后的那一份），自定义元数据整张表必须相同；标签按「名字到值」比、不看顺序；访问权限先比原始字节，不同再比解析出来的结构（Owner 的 ID、每条授权的类型、ID、URI、邮箱和权限，不看顺序，不比显示名）。对不上或者读失败 → 原始行写入 `backup_failed.txt`，`backup_failed.log` 的 `stage` 是 `verify`，日志写明哪一项、两边的值；备份对象留在备份桶里。关掉这个开关时这一步不做，每个对象少两到三次请求
9. 运行中每隔 `backup_checkpoint_interval_sec`（默认 60 秒）写一次 checkpoint：先把结果文件写到磁盘，再把「清单里这个行号之前的行都已处理完」记进结果目录下的 `backup_checkpoint.txt`；全部做完后再写最后一次。每写成功一次，`run.log` 里有一行 `backup: checkpoint <结果目录>/backup_checkpoint.txt: row N`，N 是这次写进去的行号。进程被杀后用 `-resume-backup` 从这个行号之后接着备份（见下文「备份被中断后的续跑」）

约束与说明：

- 六个文件 flag（`-list-file`/`-check-file`/`-backup-file`/`-resume-list`/`-resume-check`/`-resume-backup`）互斥；配置必须有 `backup_output_dir`，`-bkt` 那个桶必须在 `backup_buckets` 里有备份桶
- 三个备份结果文件（`backup_ok.txt`/`backup_failed.txt`/`mismatch.txt`）均写入**原始输入行**（`bkt\x1fkey\x1f<etag>` 或 `bkt\x1fkey\x1f<md5>-<partcnt>\x1foffset…`），与输入文件同构：`backup_failed.txt` 可直接作为 `-backup-file` 输入重试失败对象（行内自带 offsets）；`.log` 文件保持结构化（key + 错误详情）
- 备份失败（HEAD、读标签、读访问权限、中转、ETag 终验、写访问权限、读回核对这七步里任何一步）→ 原始输入行写入 `backup_failed.txt`，`backup_failed.log` 记录失败阶段（`stage`）与错误；多段中转失败会 AbortMultipartUpload 清理未完成分片。七个 `stage`：HEAD 失败是 `head`，读标签失败是 `tags`，读访问权限失败（或者应答正文是空的）是 `acl`，中转失败是 `upload`，ETag 终验失败是 `etag`，写访问权限失败是 `acl_write`，读回核对对不上或读备份对象出错是 `verify`。`tags` 和 `acl` 都在上传之前，所以读不了标签或访问权限的对象不会在备份桶里留下只备份了一半的对象
- **读回核对默认开**（`verify_backup_metadata`）：见流程第 8 步，存储有没有把某项信息存上，读回来比一次就知道；关掉这个开关时和从前一样，上传和写访问权限的请求成功就算成功
- **读回核对没有在私有存储上跑过**：第一次在私有存储上备份时先拿一个小清单试，看 `backup_failed.log` 里有没有 `stage=verify`。可能出现的差异：非 ASCII 自定义元数据原样写回再读回不同；多段对象在 Complete 之后写访问权限（早先的记录说有效，没有单列）；存储改写了 `Expires` 的格式，或不返回网页跳转地址；存储刚写完就读，读到的是旧值（这类行重试一次会通过）。差异不会悄悄过去：对不上的行不进 `backup_ok.txt`。要临时关掉核对，在配置里写 `verify_backup_metadata: false`
- **别的账户当主人的对象会在某一步进 `backup_failed.txt`**：实测到的是「名单属于别的账户时，私有存储拒绝把它写进备份对象的访问权限」（设计第 10 节 3b：400 `InvalidArgument`，`Invalid id`）。读不到源对象的访问权限时是 `stage=acl`（不备份字节）；读得到、但名单写不进备份对象时是 `stage=acl_write`（字节已经上传）。**没有测过**的两种情况：备份账户不是主人、却同时有读和读访问权限的授权（设计第 12 节第 2 条）；名单的主人是备份账户自己、只有被授权者里有别的账户的编号（设计第 12 节第 3 条）。后一种决定「备份账户自己是主人的对象能不能完整备份」，所以这句话没有实测依据，文档里不写它
- 覆盖上传会把对象的访问权限重置成默认值（private），所以每次备份（包括重试和续跑）都要重新写访问权限，不能假设备份桶里已有的访问权限还在
- 自定义元数据的值含非 ASCII 字符时，私有存储读回来的值是双重编码的；工具原样写回，写回后读回是否相同没有测过：这类对象第一次在私有存储上备份时可能落进 `backup_failed.txt`（`stage=verify`）
- 坏行（格式错误/bkt 不匹配）与文件模式一致：写入 `parse_failed.txt` 并跳过
- **输入文件读不出来时，进程以退出码 1 结束**：读取中途出错（例如某一行超过 1 MiB）时，已读入的行照常备份、汇总照常打印，然后报错退出，错误信息带行号。文件不存在时更早失败，因为复制清单那一步会先打开它
- 复用 `check_concurrency` 作为备份 worker 数；每个 worker 绑定一个节点、整轮不换，失败的请求不重试——流式中转一旦开始，中途失败（流不可重放）整对象记为失败
- S3 多段约束：非末段必须 ≥5MB。输入行语义是原始 part 边界（原上传本来合规）；喂入非末段小于 5MB 的行会被 S3 拒绝（EntityTooSmall）→ `backup_failed`
- `mp.txt`（mode=0 未验证多段、`-check-file` 时 HEAD 的 ETag 和行里不一样的多段对象，或行里的 offsets 放不进对象大小的多段行）**无 offsets，无法自动中转**（ETag 终验对不上），需人工补 part 边界后走 `-check-file`/`-backup-file`；不补直接喂进去，这些行会进 `parse_failed.txt`。mode=1 ETag 解析失败的对象落到根目录 `list_parse_failed.txt`（同样无 offsets，无法自动中转）
- 观测指标（无 S3 LIST，不显示 `list_*`）：进度行 `[progress] read=X list_failed=… backup_ok=… backup_failed=… backup_mismatch=… get_calls=… get_avg_ms=… (rate=N/s) backup_active=忙/总 nodes_ok=正常/总 q=obj:N`（每 `progress_interval_sec` 一行，见「进度行」）；汇总 `read: X` + `list_failed` + `get_calls` + `backup_ok: N backup_failed: N backup_mismatch: N`。`get_calls` 和 `get_avg_ms` 恒为 0：这个模式不发探测用的 RangeGet，读标签、读访问权限的请求也不计入
- **中断恢复**：进程不拦截信号，Ctrl-C / kill 都是立即退出。被杀之后用 `-resume-backup <这一轮的结果目录>` 接着备份，见下文「备份被中断后的续跑」

### 备份被中断后的续跑（`-resume-backup`）

每一轮备份都在自己的结果目录里留下两样东西：

- `backup_list.txt`：这一轮打算备份的清单。第一次备份（`-backup-file`）时是输入文件的副本；续跑时是上一轮清单里没做完的那部分。
- `backup_checkpoint.txt`：一个行号，表示这一轮的清单从第 1 行到这一行都已处理完。备份成功、备份失败、mismatch、坏行都算处理完。

进程被杀之后：

```bash
./chunked_check_tool -c config.yaml -bkt <bucket> -resume-backup <被杀那一轮的结果目录>
```

工具读出上一轮的 checkpoint，把上一轮清单里这个行号之后的行写成本轮的 `backup_list.txt`，然后开始备份。续跑的这一轮自己也会留下清单和 checkpoint，再次被杀时把它的结果目录传给 `-resume-backup` 即可。

规则：

- **checkpoint 之前的行不再处理。** 备份失败的行留在被杀的那一轮目录的 `backup_failed.txt` 里，续跑不会重试它们：每个被杀轮次的目录都要各自用 `-backup-file <目录>/backup_failed.txt` 重试一次。mismatch 的行照旧喂给 `-check-file`。
- **checkpoint 之后已经处理过的行会再做一遍。** 成功的行再备份一次，结果不变；失败的行重试一次；mismatch 的行在本轮目录里再记一次。重复的量最多是一个间隔（`backup_checkpoint_interval_sec`，默认 60 秒）里处理的行。
- **上一轮目录里没有 `backup_list.txt`**（目录传错了，或那一轮在复制完清单之前就被杀了）：报错退出，不处理任何对象。这时用原始清单重新运行 `-backup-file`。
- **`backup_checkpoint.txt` 的内容不是行号**（例如整机断电之后它成了空文件）：报错退出。删掉这个文件再续跑，会从清单的第 1 行重做，不会漏。
- **续跑之前确认上一轮的进程已经退出。** `output_dir_timestamp: false` 时，上一轮如果其实还在运行，它会在续跑这一轮换掉清单之后继续写自己的 checkpoint；之后再续跑就会跳过新清单里没处理过的行。
- `output_dir_timestamp: false` 时各轮共用一个结果目录，同样可以续跑。

## 输出

全部以 append 模式打开。目录结构（`output_dir_timestamp=true`（默认）时目录名为 `<output_dir>_<YYYYMMDD_HHMMSS>`，如 `./out` → `./out_20260908_175201`；`false` 时即 `output_dir` 本身）。扫描运行（多个桶）时，这个目录是运行目录：里面多一层以桶名命名的子目录，下面这些文件在每个桶的子目录里，运行目录本身只有 `run.log`、`prefix.txt` 和 `ownerIds.txt`（见「多个桶的扫描与补完」）。备份运行（`-backup-dir`）时同理，备份的文件在 `backup_output_dir` 下每个桶的子目录里（见「多个桶的备份与补完」）。带六个单桶参数运行时，这些文件直接在 `output_dir` 下：

```
<output_dir>/
├── run.log                     # 进程运行日志
├── list_failed.txt             # 列举失败 `prefix\x1f<marker>`；marker 是失败那一页的 marker，即上一页的 `NextMarker`（第一页失败/未启动时为单字段 prefix）。未配 `-prefix` 时根 prefix 失败写空行（合法条目，可喂 `-list-file` 续跑）
├── list_failed.log             # 列举失败结构化错误
├── parse_failed.txt            # -list-file / -check-file / -backup-file 输入解析失败的原始行（坏行、bkt 不匹配、whitespace-only 行、无效 %XX 转义）；不可自动续跑，需人工修输入文件
├── check_failed.txt            # 普通对象 RangeGet 失败 `bkt\x1fkey\x1f<md5>\x1f<owner>`（可直喂 -check-file / -backup-file 普通对象输入）
├── check_failed.log            # 普通对象 RangeGet 失败结构化错误
├── mp_check_failed.txt         # 多段分段 RangeGet 失败 `bkt\x1fkey\x1f<md5>-<partcnt>\x1f<owner>\x1foff0\x1f...`（可直喂 -check-file / -backup-file 多段输入）
├── mp_check_failed.log         # 多段分段 RangeGet 失败结构化错误
├── list_parse_failed.txt       # mode=offset 多段 ETag 解析失败 `bkt\x1fkey\x1f<服务端返回的原始 ETag>`（无 offsets，无法自动中转；直接喂回 -check-file 会进 parse_failed.txt，要检查需人工补 part 边界）
├── list_parse_failed.log       # mode=offset 多段 ETag 解析失败结构化诊断（key/owner/size/原始 ETag，不截断）
├── backup_ok.txt               # 备份成功的原始输入行（-backup-file 模式）
├── backup_failed.txt           # 备份失败的原始输入行（-backup-file 模式；可自喂重试）
├── backup_failed.log           # 备份失败结构化错误（stage=head/tags/acl/upload/etag/acl_write）
├── mismatch.txt                # HEAD 的 ETag 和行里不一样的原始行：对象在写这一行之后被改写过（-backup-file 模式；不中转；可直喂 -check-file 重查）
├── mismatch.log                # 上一行的结构化诊断：line_is_multipart/line_etag/head_etag/head_size/reason（-backup-file 模式）
├── check_list.txt              # check-file 模式本轮的清单：-check-file 时是输入文件的副本，-resume-check 时是上一轮清单里没做完的部分（check-file 模式）
├── check_checkpoint.txt        # 一个行号：本轮清单的第 1 行到这一行都已处理完；被杀后 -resume-check 从下一行接着检查（check-file 模式）
├── backup_list.txt             # 本轮打算备份的清单：-backup-file 时是输入文件的副本，-resume-backup 时是上一轮清单里没做完的部分（备份模式）
├── backup_checkpoint.txt       # 一个行号：本轮清单的第 1 行到这一行都已处理完；被杀后 -resume-backup 从下一行接着备份（备份模式）
└── <ownerID>/                  # OwnerID 为空时落到 _unknown/；-check-file 的行里没有 owner 字段时结果也落到 _unknown/
    ├── corrupted_objects.txt   # 损坏普通对象：key + ETag（Range GET 命中 chunk-signature/trailer）
    ├── ok_objects.txt          # 正常普通对象：key + ETag（主扫描 is_success_log=true 时；-check-file 恒写）
    ├── mp.txt                  # 多段对象：key + ETag `<md5>-<partcnt>`，无 offsets（multipart_check_mode=0 时全部多段；-check-file 时 HEAD 的 ETag 和行里不一样的多段对象，或行里的 offsets 放不进对象大小的多段行）
    ├── corrupted_mp.txt        # 损坏多段对象：key + ETag + offsets（分段检查命中）
    └── ok_mp.txt               # 干净多段对象（主扫描 is_multipart_success_log=true 时；-check-file 恒写）；行格式同 corrupted_mp.txt：multipart_check_mode=1 与 -check-file 都是 ETag + offsets
```

> **行分隔与转义**：所有 `bkt|key|partcnt|off...` 形式的行格式实际用 ASCII Unit Separator `\x1f`（`<US>`）作字段分隔——S3 key 可合法包含 `|`，旧 pipe 分隔会静默错切。Server 字段（key/prefix/marker/ETag）写入文件时按 S3 `encoding-type=url` 的编码规则转义（`escapeServerField`），读取侧 `QueryUnescape` 还原；含 `\x1f`、`%`、`+`、`/` 的 key 都能逐字节往返。bucket 字段来自 CLI，不转义；offsets 是纯数字，不转义（分段数在 ETag 里）；owner 非空时为 `[a-z0-9]+`，不转义。

### 失败分类与补跑链路

工具把"失败"分成几类，分别落不同文件，**每个失败文件有且仅有一个补跑入口**：

| 文件 | 触发场景 | 是否可自动补跑 | 补跑方式 |
|---|---|---|---|
| `list_failed.txt` | S3 LIST 调用失败（5xx/超时/连接错误） | 是 | `-list-file <list_failed.txt>`（从失败页 marker 续页） |
| `parse_failed.txt` | 输入文件解析失败（坏行/bkt 不匹配/whitespace-only 行/无效 %XX 转义） | 否 | 人工修输入文件后重跑 |
| `check_failed.txt` | 普通对象 RangeGet 失败（状态未知） | 是 | `-check-file check_failed.txt` 重查；确认损坏后再 `-backup-file` |
| `mp_check_failed.txt` | 多段对象分段 RangeGet 失败（状态未知） | 是 | `-check-file mp_check_failed.txt` 重查 |
| `mismatch.txt` | 对象在写这一行之后被改写过（HEAD 的 ETag 和行里不一样），这一行已过期 | 是 | `-check-file mismatch.txt` 重查当前状态 |
| `backup_failed.txt` | 备份失败（HEAD、读标签、读访问权限、中转、ETag 终验、写访问权限；`backup_failed.log` 的 `stage` 说明是哪一步） | 是 | 一个桶自己的备份用 `-backup-file <目录>/backup_failed.txt` 重试；多个桶的备份运行用 `-resume-dir <备份运行目录>`，把失败的行重试一轮 |
| `list_parse_failed.txt` | mode=offset 多段 ETag 解析失败（服务端未返回 `internal-list-mp-offset` 或 ETag 格式不合法） | 否 | 人工补 part 边界后走 `-check-file`/`-backup-file`（不补就直接喂 `-check-file`，这些行会进 `parse_failed.txt`：行里没有 offsets） |
| `mp.txt` | 未验证多段（mode=0、`-check-file` 时 HEAD 的 ETag 和行里不一样的多段对象，或行里的 offsets 放不进对象大小的多段行） | 否 | 人工补 part 边界后走 `-check-file`/`-backup-file` |

`list_failed.txt` 行格式 `prefix\x1f<marker>`：marker 是失败那一页的 marker，即上一页返回的 `NextMarker`。第一页就失败时没有 marker，整行就是单字段 `prefix`。补跑时 `-list-file` 读这些行，把 `(prefix, marker)` 作为初始状态 seed 进 BFS 队列，`processPrefix` 从该 marker 续页，避免重复枚举已成功的前几页。

### 多个桶的扫描与补完（`-resume-dir`）

配置里的 `accounts` 可以写多个账户，每个账户有自己的密钥和若干个桶。一次扫描运行按配置里的顺序逐个桶处理，一个桶做完才开始下一个；给了 `-bkt` 就只处理这一个桶。

```yaml
accounts:
  - ak: <账户1的AK>
    sk: <账户1的SK>
    buckets: [ab, cd, ef]
  - ak: <账户2的AK>
    sk: <账户2的SK>
    buckets: [gh]
```

`accounts` 的写法和 delete_marker_list_tool 相同，两个工具可以共用一份配置。启动时检查下面三种情况，有问题就报错，一个桶也不处理：

- `accounts` 至少有一项，并且每一项的 `ak`、`sk`、`buckets` 都填了。
- 同一个桶名不能出现在两个账户里。
- 桶名不能是 `.`、`..`，也不能含有 `/`、`\`。桶名会被当作目录名。

另外，扫描运行开始时会拒绝名为 `run.log`、`prefix.txt` 或 `ownerIds.txt` 的桶，因为它们的结果目录会和运行目录里的这三个文件重名。这样的桶仍然可以用带 `-bkt` 的那六个参数处理。

原来写在最外层的 `ak`、`sk` 已经去掉，旧配置启动时报错。

**目录**。每次扫描运行一个目录，目录名是 `output_dir` 加时间戳。里面是这次运行的 `run.log`、记着这次运行所用前缀的 `prefix.txt`、列出 owner 的 `ownerIds.txt`，以及每个桶的子目录：

```
out_20261219_103000/
├── run.log                  # 这次运行的记录
├── prefix.txt               # 这次运行用的前缀，没有给 -prefix 时是空文件；新的运行最先写出它
├── ownerIds.txt             # 这次执行处理的桶下面出现过的全部 owner，一行一个；每次执行开始时先删除它，走到最后再写出
├── ab/                      # 桶 ab 的结果，里面的文件见「输出」
│   ├── run.log              # 扫描 ab 时的配置、进度行和汇总
│   ├── list_checkpoint.txt
│   ├── check_failed.txt
│   └── <ownerID>/ ...
└── cd/
```

**这次运行的 `run.log`**。以 `=== accounts ===` 开头，列出每个账户（`sk` 不写），然后是一行 `run=new dir=… prefix=…` 或 `run=resume dir=… prefix=…`，说明这次执行是新的运行还是补完，以及扫描用的前缀。每个桶处理完时写一行。一个桶开始列举之前有一行 `bucket=X listing: …`，说明是从 `list_checkpoint.txt` 接着列还是从头扫；补完时开始重查之前有一行 `bucket=X checking: …`，说明是开始新一轮重查还是接着做到一半的那一轮。每个桶在自己的 `run.log` 和终端上，一次执行只有一个配置和一个汇总；列举和重查都做时，汇总里先列列举和检查的数字，再列重查的数字。所有桶处理完之后写一行 `ownerIds.txt: N owners`（N 是 `ownerIds.txt` 里的个数），然后按账户分组再写一遍，最后一行是 `buckets=N ok=A not_ok=B`。每个桶的行带着它自己的汇总里的数字，写成 `名字=值`，和它子目录里 `run.log` 的 `=== summary ===` 相同，所以不用再进每个目录去看：

```
2026/12/19 10:41:09 account=0 ak=<账户1的AK> sk=*** buckets=[ab, cd, ef]
2026/12/19 10:41:09 bucket=ab scan ok list_all=124134 list_obj=124120 list_mp=14 list_calls=1300 get_calls=124134 ok_obj=124119 corrupt_obj=12 ok_mp=11 corrupt_mp=3 list_failed=0 list_parse_failed=0 check_failed=0 mp_check_failed=0 journal_snapshot_failed=0 total_sec=200.00
2026/12/19 10:41:09 bucket=cd scan failed list_all=3012 list_obj=3010 list_mp=2 list_calls=12 get_calls=3012 ok_obj=3004 corrupt_obj=0 ok_mp=1 corrupt_mp=1 list_failed=3 list_parse_failed=0 check_failed=5 mp_check_failed=0 journal_snapshot_failed=0 total_sec=405.00
2026/12/19 10:41:09 ownerIds.txt: 37 owners
2026/12/19 10:41:09 buckets=2 ok=1 not_ok=1
```

- `scan` 后面是列举和检查的数字，`recheck` 后面是重查的数字。同一次执行里一个桶既列举了又重查了，就有两行。
- 数字只属于这一次执行，几次执行的数字不相加。一个桶分几次执行才做完时，每次执行各有一行。
- 已经做完的桶记为 `skipped`，存储拒绝访问的桶记为 `not_scanned err=<原因>`，这两种不带数字。
- 进度行只写到终端和桶自己的 `run.log`，不写进这次运行的 `run.log`。

**`ownerIds.txt`**。所有桶处理完之后写出，一行一个 ownerId，内容是这次执行处理的每个桶的子目录下面出现过的全部目录名：

- 去重，按字符串顺序排列，所以 `_unknown` 排在小写字母开头的 ownerId 前面。
- 每个子目录都算，不管里面有没有结果文件。`_unknown` 也在其中，它放的是 Owner.ID 为空的对象。
- 这个文件不等于「有问题的 owner」。默认配置（`is_success_log: false`、`multipart_check_mode: 0`）不记录正常的普通对象，多段对象都记在 `mp.txt` 里。所以对象全部是正常的普通对象的 owner 不在文件里，有多段对象的 owner 在文件里。把 `is_success_log` 设为 `true`，有正常普通对象的 owner 也会出现在文件里。
- 每次执行一开始先删除这个文件，所有桶处理完之后再写出。所以运行中途停下时没有这个文件：留在磁盘上的列表会和目录对不上。删除失败时，运行在处理任何桶之前报错退出。
- 带 `-bkt` 时只列这一个桶的；用 `-resume-dir` 补完所有桶之后，列的是这次运行里所有桶的目录。

**退出码**。所有桶都是 `ok` 或 `skipped` 时是 0；否则是 1，并提示用 `-resume-dir` 补完。`ownerIds.txt` 删不掉、读不出来或写不出来时也是 1。读不出来或写不出来时 `run.log` 里有一行 `ownerIds.txt: not written err=<原因>`；再执行一次 `-resume-dir` 会重写这个文件。

**一个桶做完的条件**。下面三条都满足就是做完了：

- 它的 `list_checkpoint.txt` 是空文件。
- `check_failed.txt` 和 `mp_check_failed.txt` 是空的，或者不存在。
- 没有做到一半的重查，也就是没有 `check_list.txt`，或者 `check_checkpoint.txt` 里的行号不小于 `check_list.txt` 的行数。

**补完**。

```bash
./chunked_check_tool -c config.yaml -resume-dir out_<时间戳>
```

重复执行这条命令，直到退出码为 0。每次执行，每个没做完的桶按下面的顺序处理，每一类最多做一轮。这次执行里新出现的失败留给下一次执行，命令自己不循环，因为有的失败重试多少次都还在，例如对象已经被删，每次检查都返回 404。

1. 已经做完的桶跳过。
2. 决定列举怎么做。`list_checkpoint.txt` 是空文件，就不再列举。它能读出来，就从它接着扫。它不存在，或者读不出来（例如最后一行不完整），就删掉这个桶目录里旧的结果，从头扫描。从头扫描用 `prefix.txt` 里记的前缀。
3. 重查之前检查失败的对象。没有做到一半的重查时，把 `check_failed.txt` 和 `mp_check_failed.txt` 里的行写成这一轮重查的清单 `check_list.txt`，再删掉这两个文件。如果文件最后一行没有换行符，说明它是进程被杀时写了一半的，这一行不重查。
4. 做第 2 步决定的列举。接着扫之前先删掉 `list_failed.txt`：它里面的目录都会被重新列到，留着会让下一轮把旧的失败再重试一遍。
5. 继续那一轮做到一半的重查，包括第 3 步开始的那一轮：从 `check_checkpoint.txt` 记的行号的下一行开始。
6. 按上面的条件判断这个桶现在是不是做完了。

第 3 步在第 4 步之前。接着扫时新列出来的对象里可能有检查失败的，它们写进新的 `check_failed.txt`，留给下一次执行。

运行开始后加进 `accounts` 的桶，在运行目录里还没有自己的子目录，补完时按第 2 步从头扫描，用的也是 `prefix.txt` 里记的前缀；其他桶照常按各自的进度处理。从配置里去掉的桶不会被处理。

重查的结果写在失败行里 owner 对应的目录下，和扫描的结果放在一起。重查正常的对象是否写进 `ok_objects.txt`、`ok_mp.txt`，和扫描一样由 `is_success_log`、`is_multipart_success_log` 决定。用改动之前的版本写下的失败行里没有 owner，重查的结果仍然写到 `_unknown/`。

**出错时**。

- 存储应答了，但拒绝访问某个桶（403 密钥不对、404 桶不存在、5xx 等）：这个桶记为 `not_scanned`，接着处理下一个桶。
- 存储没有应答（连接不上、超时），一个节点都不应答：整次运行停下，退出码 1。一次执行的第一个桶要求每个节点都应答；之后的桶只要有一个节点应答就继续，不应答的节点记在桶自己的 `run.log` 里（一行 `preflight: endpoint … failed`），绑定在它上面的 worker 会慢下来。
- 处理某个桶时出错，例如结果文件创建不了：整次运行停下，退出码 1。再次执行 `-resume-dir` 时接着做这个桶。
- 结果写不到磁盘，例如磁盘满了：`list_checkpoint.txt` 只在结果写到磁盘之后才写，所以这样的桶不会变成 `ok`。原因看这个桶自己的 `run.log` 和汇总里的 `journal_snapshot_failed`。
- `-resume-dir` 给的目录不是一次扫描运行的目录：报错退出，目录里的文件不动。
- `-resume-dir` 给的目录里没有 `prefix.txt`，或者这个文件读不出来：报错退出，不处理任何桶。没有这个文件，就不知道这次运行当初用的前缀。

**使用时注意**。

- 补完之前确认上一次执行已经退出。`-resume-dir` 的目录是固定的，两次执行同时进行会写同名的临时文件（`check_list.txt.tmp`、`list_checkpoint.txt.tmp` 等），清单和进度文件都可能写坏。
- 整机断电之后，如果 `check_checkpoint.txt` 的内容不是行号（例如成了空文件），每次 `-resume-dir` 都会报错停下。删掉这个文件再补完，这一轮重查会从第一行重做，不会漏。
- 两次执行之间改了配置（例如 `is_check`、`multipart_check_mode`），已经做完的桶仍然跳过，不会按新的配置重做。要按新的配置重新扫描，请开始一次新的运行。
- `ok` 不看 `mp.txt` 和 `list_parse_failed.txt`。没有被校验的多段对象不影响一个桶是否做完，它们的数量在每个桶结果行的 `list_mp` 和 `list_parse_failed` 里。
- 运行中途停下时，`run.log` 里有一行 `bucket=<桶名> stopped err=<原因>`。某个桶的 `list_checkpoint.txt` 读不出来、因此从头扫描时，这个桶自己的 `run.log` 里有一行说明原因。

**只处理一个桶的六个参数**。`-list-file`、`-check-file`、`-backup-file`、`-resume-list`、`-resume-check`、`-resume-backup` 必须和 `-bkt` 一起用，行为和以前相同：结果直接写在 `output_dir`（备份是 `backup_output_dir`）下，不多一层桶目录。它们可以从某个桶的子目录里读文件，例如 `-check-file out_<时间戳>/ab/check_failed.txt`；`-resume-list` 可以指向某个桶的子目录，只接着扫这一个桶。

### 多个桶的备份与补完（`-backup-dir`、`-resume-dir`）

扫描运行（见上一节）查出损坏对象之后，把扫描运行的目录交给工具，一条命令就按配置的顺序逐个桶备份；被杀或者有失败之后，一条命令补完。备份一个桶的做法和「backup-file 模式」相同，只是清单不用自己拼：清单里一行是一个要备份的对象，工具从扫描目录里把每个桶的行读出来。

每个源桶要有自己的备份桶，写在配置的 `backup_buckets` 里。对象按原来的对象名写进备份桶，两个源桶共用一个备份桶时，同名的对象会互相覆盖。下面的例子沿用上一节的账户（账户 1 有 ab、cd、ef，账户 2 有 gh），其中 ef 故意没有配备份桶：

```yaml
backup_buckets:        # 源桶名: 备份桶名
  ab: ab_backup
  cd: cd_backup
  gh: gh_backup
```

读源桶和写备份桶用的都是源桶所属账户的密钥，所以每个备份桶要建在这个账户能写的位置。

`backup_buckets` 有三个检查：

- 两个源桶不能映射到同一个备份桶。例如 `ab` 和 `cd` 都写 `ab_backup`，报错 `backup_buckets: buckets "ab" and "cd" both back up into "ab_backup"`。
- 备份桶不能是 `accounts` 里的桶。否则备份会把那个源桶里同名的对象盖掉。
- 清单里有行的桶必须在 `backup_buckets` 里。没有的话，这个桶记为 `not_backed_up`（没有备份）并写明原因，接着处理下一个桶；清单是空的桶不需要备份桶。

前两个检查在任何备份开始时做，检查的是整份 `backup_buckets`：单桶的 `-backup-file`、`-resume-backup` 在启动时报用法错误（退出码 2），备份运行（下面说的、处理多个桶的运行）在开始时报错（退出码 1），这时还没有写任何文件。值为空的条目、源桶不在 `accounts` 里的条目不检查。

**目录**。每次备份运行一个目录，目录名是 `backup_output_dir` 加时间戳。里面是这次运行的 `run.log`、`scan_dir.txt` 和每个桶的子目录；子目录里的文件和 `-bkt <桶名> -backup-file` 的结果目录相同：

```
backup_20261219_150000/
├── run.log                   # 这次运行的记录
├── scan_dir.txt              # 这次备份读的扫描目录，里面是它的绝对路径
├── ab/
│   ├── run.log               # 备份 ab 时的配置、进度行和汇总
│   ├── backup_list.txt       # ab 的清单：从扫描目录里合并出来的，106 行
│   ├── backup_checkpoint.txt # 行号记录：清单里到第几行已经处理完
│   ├── backup_ok.txt
│   ├── backup_failed.txt
│   ├── mismatch.txt
│   └── ...
├── cd/                       # cd 没有损坏对象，backup_list.txt 是空文件
├── ef/
└── gh/
```

补完时结果写回原来的目录，不新建带时间戳的目录。备份运行开始时会拒绝名为 `run.log`、`scan_dir.txt` 的桶，因为它们的结果目录会和运行目录自己的文件重名；这样的桶可以用带 `-bkt` 的 `-backup-file`、`-resume-backup` 处理。`output_dir_timestamp: false` 时目录是固定的，新的运行在合并清单之前先删掉每个桶子目录里旧的 `.txt` 和 `.txt.tmp`，`run.log` 留着，不让旧的清单被当成这一次的。

**新的运行分两步**，第二步在第一步全部做完之后才开始：

```bash
./chunked_check_tool -c config.yaml -backup-dir out_<时间戳>      # 只备份一个桶时加 -bkt <桶名>
```

1. **合并清单**。对配置里的每个桶，把扫描目录里这个桶的损坏对象行合并成它自己的 `backup_list.txt`：按目录名的顺序读 `<扫描目录>/<桶名>/` 下每个 owner 目录里的 `corrupted_objects.txt` 和 `corrupted_mp.txt`，行原样抄过去，不解析、不排序、不去重。例如 ab 在扫描目录里有三个 owner 目录：`owner_a` 的两个文件是 60 行和 4 行，`owner_b` 只有 40 行的 `corrupted_objects.txt`，`_unknown` 有 2 行，合并出来的清单就是 106 行，`_unknown` 的 2 行排在最前面（下划线排在小写字母前面）。某个文件的最后一行没有换行符，说明它是扫描被杀时写了一半的，这一行不抄，在这个桶自己的 `run.log` 里记一行。扫描恢复后又往这个文件写过行的，半行是单独的一条短行，会抄进清单，备份时进 `parse_failed.txt`，它后面的行照常备份。扫描目录里没有这个桶的目录时，清单是空文件。合并时读取出错（某个文件打不开、读不出）：整次运行停下并报错，这时还没有备份任何对象，用 `-backup-dir` 重新开始。
2. **逐个桶备份**。清单全部合并完才开始备份第一个桶，一个桶做完才开始下一个。每个桶开始时 `run.log` 里记一行 `bucket=<桶名> start`。从第一行 `bucket=X start` 起，这次备份运行不再读扫描目录，之后被杀也不需要它：补完只看备份目录。

备份一个桶的做法和 `-bkt <桶名> -resume-backup <这个桶的目录>` 相同：检查源桶能不能访问 → 把清单归档到这个桶的备份桶（`.backup_lists/backup_list_<时间戳>.txt`）→ 逐行处理（HEAD、比 ETag、读标签和访问权限、中转、比对 ETag、写访问权限）→ 最后一次行号记录。清单是空的桶不备份，也不发任何请求，结果行里的数字都是 0。

`scan_dir.txt` 只记这次备份的清单来自哪个扫描目录，工具不用它读任何文件。它用在两处：补完时 `run=resume dir=… scan_dir=…` 那一行里的 `scan_dir=` 是它的内容；清单合并完之前被杀的运行不补完、要重新开始，这时 `-resume-dir` 的报错里用它给出重新开始的命令。

**读到扫描还没做完的桶**。合并一个桶的清单之前，工具按上一节「一个桶做完的条件」判断这个桶的扫描做完没有。没做完时备份照做，扫描目录里已经有多少行就备份多少行，同时在 `run.log` 里记一行，提醒这个桶以后要再备份一次：

```
2026/12/19 15:00:00 bucket=gh scan not finished: the listing of its scan is not done; the rows read are those the scan had written so far — back the bucket up again with -bkt gh -backup-dir /data/out_20261219_103000 once its scan is finished
```

冒号后面是原因，是下面四种里遇到的第一个：

- 扫描目录里没有这个桶的目录：`no results of a scan in <目录>`
- 列举还没做完（`list_checkpoint.txt` 不是空文件，或者不存在）：`the listing of its scan is not done`
- 有检查失败的对象还没有重查（`check_failed.txt` 或 `mp_check_failed.txt` 不为空）：`objects whose check failed are not rechecked`
- 有重查做到一半：`a recheck of its scan is in progress`

这一行在合并清单时写，所以都在第一行 `bucket=<桶名> start` 之前。它不影响退出码，汇总的末行用 `scan_unfinished` 数出这样的桶有几个。扫描做完之后，用 `-bkt <桶名> -backup-dir <扫描目录>` 对这个桶再备份一次；这是一次新的运行，有自己的目录，这个桶所有的行再传一遍。

**这次运行的 `run.log`**。以 `=== backup accounts ===` 开头（扫描运行的第一行是 `=== accounts ===`，`-resume-dir` 靠这一行分辨目录是哪一种运行的），每个账户一行，然后是一行 `run=new dir=… scan_dir=…` 或 `run=resume dir=… scan_dir=…`，说明这次执行是新的运行还是补完；`scan_dir=` 后面是 `scan_dir.txt` 的内容，补完时目录里没有这个文件就是空的。之后是每个桶的行，最后是按账户分组的汇总。上面的例子第一次执行是这样的：

```
2026/12/19 15:00:00 === backup accounts ===
2026/12/19 15:00:00 account=0 ak=<账户1的AK> sk=*** buckets=[ab, cd, ef]
2026/12/19 15:00:00 account=1 ak=<账户2的AK> sk=*** buckets=[gh]
2026/12/19 15:00:00 run=new dir=backup_20261219_150000 scan_dir=/data/out_20261219_103000
2026/12/19 15:00:00 bucket=gh scan not finished: the listing of its scan is not done; the rows read are those the scan had written so far — back the bucket up again with -bkt gh -backup-dir /data/out_20261219_103000 once its scan is finished
2026/12/19 15:00:00 bucket=ab start
2026/12/19 15:10:00 bucket=ab backup ok read=106 backup_ok=104 backup_failed=0 backup_mismatch=2 parse_failed=0 total_sec=600.00
2026/12/19 15:10:00 bucket=cd start
2026/12/19 15:10:00 bucket=cd backup ok read=0 backup_ok=0 backup_failed=0 backup_mismatch=0 parse_failed=0 total_sec=0.00
2026/12/19 15:10:00 bucket=ef start
2026/12/19 15:10:00 bucket=ef not_backed_up err=backup_buckets has no backup bucket for bucket ef, which has 12 rows to back up
2026/12/19 15:10:00 bucket=gh start
2026/12/19 15:13:00 bucket=gh backup ok read=7 backup_ok=7 backup_failed=0 backup_mismatch=0 parse_failed=0 total_sec=180.00
2026/12/19 15:13:00 === batch summary ===
2026/12/19 15:13:00 account=0 ak=<账户1的AK> sk=*** buckets=[ab, cd, ef]
2026/12/19 15:13:00 bucket=ab backup ok read=106 backup_ok=104 backup_failed=0 backup_mismatch=2 parse_failed=0 total_sec=600.00
2026/12/19 15:13:00 bucket=cd backup ok read=0 backup_ok=0 backup_failed=0 backup_mismatch=0 parse_failed=0 total_sec=0.00
2026/12/19 15:13:00 bucket=ef not_backed_up err=backup_buckets has no backup bucket for bucket ef, which has 12 rows to back up
2026/12/19 15:13:00 account=1 ak=<账户2的AK> sk=*** buckets=[gh]
2026/12/19 15:13:00 bucket=gh scan not finished: the listing of its scan is not done; the rows read are those the scan had written so far — back the bucket up again with -bkt gh -backup-dir /data/out_20261219_103000 once its scan is finished
2026/12/19 15:13:00 bucket=gh backup ok read=7 backup_ok=7 backup_failed=0 backup_mismatch=0 parse_failed=0 total_sec=180.00
2026/12/19 15:13:00 buckets=4 ok=3 not_ok=1 scan_unfinished=1
```

- `bucket=<桶名> backup <ok|failed> <数字>`：数字是这个桶这次执行的汇总里的 `read`、`backup_ok`、`backup_failed`、`backup_mismatch`、`parse_failed`，`total_sec` 在最后，和它自己 `run.log` 里的汇总相同。清单的行都处理完、没有失败的行是 `ok`，否则是 `failed`。
- `bucket=<桶名> not_backed_up err=<原因>`：这次执行没有备份这个桶的任何一行。原因是存储拒绝访问它（403 密钥不对、404 桶不存在、5xx 等），往它的备份桶写清单归档时被拒绝，或者清单有行而 `backup_buckets` 里没有它。
- 每个桶处理完时写一行结果，所有桶处理完之后按账户分组再写一遍，末行是 `buckets=N ok=A not_ok=B scan_unfinished=K`：N 是这次执行处理的桶数，A 是 `ok` 的个数（补完时跳过的桶也算在内），B 是其余的个数，K 是合并清单时扫描还没做完的桶数。
- 数字只属于这一次执行，几次执行的数字不相加。一个桶分几次执行才做完时，每次执行各有一行。
- 运行在某个桶上中途停下时（存储没有应答、读扫描目录出错、处理这个桶时出错），有一行 `bucket=<桶名> stopped err=<原因>`，这次执行没有汇总。
- 进度行只写到终端和桶自己的 `run.log`，不写进这次运行的 `run.log`。

**退出码**。所有桶都是 `ok` 或 `skipped` 时是 0；否则是 1，并提示用 `-resume-dir` 补完，例如 `1 of 4 buckets are not ok; to finish them run again with -resume-dir backup_20261219_150000`。读到扫描没做完的桶不影响退出码。命令行写错（例如 `-backup-dir` 和 `-prefix` 一起给）是 2。

**一个桶做完的条件**。两条都满足就是做完了：

- `backup_checkpoint.txt` 里的行号不小于 `backup_list.txt` 的行数（没有行号文件算 0），也就是清单里的行都处理完了。
- `backup_failed.txt` 没有行，或者不存在。

`mismatch.txt`（对象在扫描之后被改写过，没有中转）和 `parse_failed.txt` 不影响，它们的数量在结果行的 `backup_mismatch` 和 `parse_failed` 里。

**补完**。

```bash
./chunked_check_tool -c config.yaml -resume-dir backup_<时间戳>      # 只补一个桶时加 -bkt <桶名>
```

重复执行这条命令，直到退出码为 0。补完只看备份目录，不读扫描目录。每次执行，每个桶按顺序看第一个符合的情况：

1. 行号小于清单的行数：做到一半被杀，接着做。清单不改写，直接从 `backup_checkpoint.txt` 记的行号的下一行接着做，行号沿用清单里原来的编号。动手之前记一行 `bucket=<桶名> backup: go on from row <N>`，N 是从清单的第几行开始（行号加 1）。
2. 行号等于清单的行数，`backup_failed.txt` 有行：重试一轮。动手之前记一行 `bucket=<桶名> backup: new round from backup_failed.txt`，再把 `backup_failed.txt` 里的行写成新的 `backup_list.txt`，删掉 `backup_failed.txt`，从第 1 行做。这一轮里新出现的失败留给下一次执行，命令自己不循环，因为有的失败重试多少次都还在，例如对象已经被删。
3. 行号等于清单的行数，`backup_failed.txt` 没有行或者不存在：做完了，记 `bucket=<桶名> skipped`，它的文件不动。

行号比清单的行数大时哪一条都不符合：整次运行停下并报错，这个桶既不跳过也不接着做（这种状态怎么来的、怎么处理，见下面「使用时注意」里「整机断电之后」那一条）。

没做完的桶如果不在 `backup_buckets` 里（两次执行之间配置改过），记 `not_backed_up`，它的文件不动。换个例子看补完的结果：第一次执行做到 gh 的第 4 行时被杀（gh 的清单是 7 行，行号记录是 4），ef 仍然没有备份桶。补完一次时，ab、cd 记 `skipped`；ef 的备份桶补进配置之后从第 1 行做，12 行里 1 行失败，结果是 `failed`；gh 先记一行 `bucket=gh backup: go on from row 5`，再从第 5 行接着做完。这次执行的退出码是 1，因为 ef 有失败的行；再补完一次，ef 先记一行 `bucket=ef backup: new round from backup_failed.txt`，那一行重试成功，退出码 0。

接着做和重试一轮都按「备份被中断后的续跑」的做法从行号记录接着备份：最后一个行号记录之后已经处理过的行会再做一遍，最多一个 `backup_checkpoint_interval_sec` 间隔（默认 60 秒）里处理的行。

**重试一轮的顺序**：先写新的清单，再删 `backup_failed.txt`，顺序不能反。中间被杀时，这些行同时在新清单和失败文件里，下一次执行按「做到一半」接着做，之后失败文件里的旧行再重试一次：重复，不漏。反过来先删失败文件，中间被杀时这些行两边都没有了，桶会被错判成做完。写清单用的是换清单的写法：先写临时文件、写到磁盘，删掉旧的行号记录，再改名。所以新的清单要么完整、要么不出现；旧的行号记录也不会留下来指向新的清单（留着它，新清单比它短时每次续跑都报错，比它长时会跳过前面的行，而那些对象的失败记录已经删掉了）。

**补完之前的检查**。下面三项任何一项不满足，就报错退出（退出码 1），不处理任何桶，也不动任何文件：

- 目录的 `run.log` 说明它是一次备份运行的目录（里面有 `=== backup accounts ===` 这一行）。
- 这次要处理的每个桶（配置里的全部桶，或者 `-bkt` 指定的那一个）的子目录里都有 `backup_list.txt`。有桶没有时，工具分不清是下面哪一种情况，所以报错里两种都写出来，各配一条命令。命令里的扫描目录取自 `scan_dir.txt`；这个文件读不出来时，命令里写的是 `<scan dir>`，报错里会说明。
  - 这次运行是在清单合并完之前被杀的，还没有备份任何对象。整个运行重新开始：`-backup-dir <扫描目录>`，当初带了 `-bkt` 的再带上同一个 `-bkt`。
  - 这个桶不在这次运行里：运行当初是带 `-bkt` 启动的，或者这个桶是运行开始之后才加进 `accounts` 的。用 `-bkt <桶名> -backup-dir <扫描目录>` 单独备份它。其他桶补完时要一个桶执行一次：`-resume-dir <备份目录> -bkt <桶名>`。默认的 `output_dir_timestamp: true` 下，单独备份是一次新的运行，有自己的目录；原来那个备份目录不带 `-bkt` 就一直补不完。以后恢复对象时，两个目录里的 `backup_ok.txt` 都要用。

  清单在、但是看不了（例如没有权限）时，报的是那个错误，不带这两条命令。
- `backup_buckets` 通过上面前两个检查。

**出错时**。

- 检查源桶时存储应答了，但拒绝了（403 密钥不对、404 桶不存在、5xx 等）：这个桶记 `not_backed_up`，接着处理下一个桶。解决之后执行 `-resume-dir`：还没开始备份过的桶从第 1 行做，上次做到第 N 行时停下的桶从第 N+1 行接着做。
- 往备份桶写的时候被拒绝（错误里带 HTTP 状态码，例如备份桶不存在、没有写权限），并且这次拒绝让这个桶的备份到此为止：这个桶记 `not_backed_up`，接着处理下一个桶。实际上就是清单归档那一步，它是往备份桶写的第一个请求。清单归档之后中转某个对象时被拒绝的，只是这一行失败（进 `backup_failed.txt`），这个桶的结果是 `failed`，由 `-resume-dir` 重试。
- 存储没有应答（连接不上、超时），一个节点都不应答：整次运行停下，退出码 1。一次执行的第一个桶要求每个节点都应答；之后的桶只要有一个节点应答就继续，不应答的节点记在桶自己的 `run.log` 里（一行 `preflight: endpoint … failed`），绑定在它上面的 worker 会慢下来。
- 合并清单时读扫描目录出错：整次运行停下，这时还没有备份任何对象，用 `-backup-dir` 重新开始。
- 处理某个桶时出错（结果文件建不了、清单数不出行数、`backup_checkpoint.txt` 的内容不是行号、它的行号比清单的行数还大、`backup_failed.txt` 不是不存在却看不了）：整次运行停下，退出码 1，`run.log` 里有一行 `bucket=<桶名> stopped err=<原因>`。解决之后再执行 `-resume-dir`，接着做这个桶。只有文件不存在才算没有失败的行，别的原因不把桶当成做完的。
- 结果写不到磁盘（例如磁盘满了）：行号记录只在结果文件写到磁盘之后才写，所以这样的桶不会变成 `ok`，退出码是 1。原因在这个桶自己的 `run.log` 里。
- `-backup-dir` 给的目录不是扫描运行的目录，或者就是 `backup_output_dir` 这个目录本身：报错退出（退出码 1），不创建备份运行的目录，不写任何文件。后一种情况只在 `output_dir_timestamp: false` 时才会遇到（默认的时间戳目录是新的，不会和扫描目录相同），必须拒绝：新的运行会删掉每个桶子目录里旧的 `.txt`，和扫描目录是同一个目录时删掉的就是扫描自己的结果。
- `-resume-dir` 给的目录不是任何一种运行的目录：报错退出，目录里的文件不动；给的是扫描运行的目录时补完的是扫描。

**使用时注意**。

- 补完之前确认上一次执行已经退出。两次执行同时进行会写同名的临时文件，清单和行号记录都可能写坏。
- 整机断电之后，如果 `backup_checkpoint.txt` 的内容不是行号（例如成了空文件），或者它的行号比清单的行数还大（它说的是另一份清单，照它接着做会漏掉这个桶清单里的行），每次 `-resume-dir` 都会报错停下。删掉这个文件再补完，这个桶从清单的第 1 行重做，不会漏。
- 合并清单时被杀的运行不补完，重新开始：`-resume-dir` 会报错并给出重新开始的命令。这时还没有对象被备份，重新开始只是把清单再合并一遍，不损失什么。
- 扫描目录在清单合并完之前不能动。合并只发生在新的运行一开始，这期间被杀的话要靠扫描目录重新开始；合并完之后这次备份运行不再读它，怎么补完都不需要它。以后恢复对象时还要用它：每个对象原来的 owner 是它在 `<扫描目录>/<桶名>/` 下那个目录的名字，要恢复哪些对象看备份运行目录里每个桶的 `backup_ok.txt`。所以建议一直留着扫描目录，也不要把同一个桶重新从头扫描到同一个目录（`output_dir_timestamp: false` 时不带 `-resume-dir` 再运行就是），那会删掉旧的扫描结果。
- `run.log` 里有 `scan not finished` 这样的行，或者末行的 `scan_unfinished` 不是 0，说明有桶在扫描做完之前就备份了，以后要再备份一次（见上面「读到扫描还没做完的桶」）。
- 重复的行会备份两次。扫描被杀后续跑时重查过的对象，在损坏文件里会出现两次，`read` 和 `backup_ok` 各算两次，对象被相同的字节覆盖。这样的桶里还可能有一行是两行粘在一起的（被杀时一行只写进去一部分，续跑的结果接在它后面），这一行备份时读不懂，进 `parse_failed.txt`；它开头的那个对象在文件后面有完整的行，所以不影响备份，不用处理。
- 备份运行被 kill -9 时会在备份桶遗留未完成的分段上传，和 `-backup-file` 相同。
- 两次执行之间改了配置（例如换了某个桶的备份桶），已经做完的桶仍然跳过。
- 恢复出来的对象属于谁，不在备份的设计里。有一点要注意：私有存储按上传的人记对象属于谁，这是推断（从一个桶里有多个 owner 推出来的，见设计文档 `docs/superpowers/specs/2026-12-19-batch-backup-design.md` 第 16 节），没有验证过。如果恢复时用源桶所属账户的密钥把对象写回源桶，写回的对象就属于这个账户，不是对象原来的 owner。

### 停止与断点续传

工具不拦截任何信号。Ctrl-C、kill、`kill -9` 效果一样：进程立即退出，不执行收尾代码——不打印汇总，结果文件可能缺最后 3 秒的行，末行可能是半行。之后恢复的那次执行再往这个文件写之前会先补一个换行，所以半行不会和后面的行连在一起。

被杀之后按运行模式续跑：

- 扫描运行（多个桶）：`-resume-dir <运行目录>`，每个没做完的桶接着做，见上一节「多个桶的扫描与补完」。只接着扫一个桶时用 `-bkt <桶名> -resume-list <目录>`。两者都最多重做一个快照间隔的进度（默认 30 分钟，见 `list_checkpoint_interval_sec`）。`list_checkpoint.txt` 是覆盖式快照，只有还没做完的目录，每次快照整体重写并 fsync（整机断电也能续跑）。续跑要用和被杀那一轮相同的 `max_keys`：不同的话页的边界会变，对不上的页子目录会多重复一遍（不会漏检）
- check-file（`-check-file`、`-resume-check`）：`-resume-check <被杀那一轮的结果目录>`，从那一轮 checkpoint 之后的那一行接着检查，最多重做一个间隔（默认 60 秒，见 `check_checkpoint_interval_sec`）里处理的行（见上文「check-file 被中断后的续跑」）
- 备份（`-backup-file`、`-resume-backup`）：`-resume-backup <被杀那一轮的结果目录>`，从那一轮 checkpoint 之后的那一行接着备份，最多重做一个间隔（默认 60 秒，见 `backup_checkpoint_interval_sec`）里处理的行（见上文「备份被中断后的续跑」）
- 备份运行（多个桶，`-backup-dir`）：`-resume-dir <备份运行目录>`，每个没做完的桶从行号接着做，或者把失败的行重试一轮，同样最多重做一个间隔里处理的行（见上文「多个桶的备份与补完」）。合并清单做到一半被杀的运行不补完，用 `-backup-dir` 重新开始

S3 扫描的汇总最后一行是 `journal_snapshot_failed: N`，即这一轮写快照失败的次数。不是 0 时到 `run.log` 里找 `journal: snapshot` 的错误行：这一轮的 `list_checkpoint.txt` 可能是旧的，也可能根本不存在。

备份模式（`-backup-file`、`-resume-backup`）每写成功一次 checkpoint，`run.log` 里有一行 `backup: checkpoint <结果目录>/backup_checkpoint.txt: row N`，N 是这次写进去的行号。备份被杀之后看它最后一行，就知道 checkpoint 到了第几行。写不出来的那次是一行 `backup: checkpoint not written: …`，上一个 checkpoint 保留。

**跨轮合并**：一个扫描运行的所有执行（第一次和每次 `-resume-dir`）都写进同一个运行目录，每个桶的子目录里是它到目前的结果。补完命令重复执行到退出码为 0，就是全部做完。

完整运维流程：

```bash
# 1 全量扫描配置里的所有桶
./chunked_check_tool -c config.yaml [-prefix P]                 → out_<t1>/<桶名>/
# 2 补完：没做完的桶接着扫、失败的重试，重复执行到退出码为 0
./chunked_check_tool -c config.yaml -resume-dir out_<t1>
# 3 重查仍然失败的对象（可选：对象被删这类失败重试多少次都还在，由使用者查看后决定）
#   两个失败文件在桶自己的目录里，不在 owner 目录里；一次只重查一个桶
cat out_<t1>/B/check_failed.txt out_<t1>/B/mp_check_failed.txt | sort -u > retry.txt
./chunked_check_tool -c config.yaml -bkt B -check-file retry.txt
# 4 备份：输入是扫描运行的目录，每个桶的清单由工具合并；被杀或有失败时补完，重复执行到退出码为 0
./chunked_check_tool -c config.yaml -backup-dir out_<t1>             → backup_out_<t>/<桶名>/
./chunked_check_tool -c config.yaml -resume-dir backup_out_<t>
```

**stats 注意**：补跑（`-list-file` 或 append 模式重跑）会让 `list_obj`/`list_mp`/`ok_obj`/`corrupt_mp` 等 atomic 计数器累加重复对象——summary 数字会翻倍，结果文件会有重复行。这是已知行为：append 模式不去重，使用者需自行知晓。`corrupted_mp.txt` 单文件内字节级重复行可用 `sort -u` 去重（同一对象同 offsets 字节级相同）。