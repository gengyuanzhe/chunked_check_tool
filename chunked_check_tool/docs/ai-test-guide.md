# chunked_check_tool 批量扫描与备份 — 测试指南

本指南给执行测试的 AI 使用。先说明三条命令各自做什么、结果写在哪里，再列出要覆盖的测试用例。每个用例都写明准备、操作、期望；期望只用退出码、`run.log` 和结果文件里能看到的东西。对应代码版本：main `714246d`。

工具的用途：检查 S3 桶里因 aws-chunked 上传 BUG 而损坏的对象（对象字节里残留分帧格式、签名头或 trailer 标记），列出损坏对象，并能把它们按字节备份到备份桶。

对源桶只做读操作（LIST / HEAD / GET），不改不删源桶数据；写入只发生在备份桶。工具不拦截信号：Ctrl-C 和 kill -9 效果相同，续跑靠进度文件。

字段分隔符：所有结果文件用 `\x1f`（ASCII Unit Separator，下文记作 `<US>`）分隔字段，不是 `|`。几种行的写法：

- 对象行：`桶<US>key<US>ETag`。多段对象在 ETag 后面还有分段偏移。
- 检查失败、重查失败的行：`桶<US>key<US>ETag<US>owner`，比对象行多一个 owner 字段。

## 1. 准备

```bash
go build -o chunked_check_tool .
```

config.yaml 最小示例：

```yaml
endpoints:
  - 127.0.0.1:9100        # 存储地址 ip:port
scheme: http              # http 或 https
accounts:                 # 一个或多个账户，每个账户带自己的桶
  - ak: <AK>
    sk: <SK>
    buckets: [bucket-a, bucket-b]
output_dir: ./out                # 扫描结果目录（运行时追加 _时间戳）
backup_output_dir: ./backup_out  # 备份结果目录（同样追加 _时间戳）
backup_buckets:                  # 每个源桶配自己的备份桶（备份命令需要）
  bucket-a: bucket-a-backup
  bucket-b: bucket-b-backup
is_success_log: true             # 把正常的普通对象也记进 ok_objects.txt，便于比对
create_backup_bucket: false      # 备份桶不存在时是否自动创建，默认关闭
```

造测试数据（以本地 minio 和 `mc` 为例；本地 minio 能完成本指南的全部用例）：

- 正常对象：`mc cp 本地文件 alias/bucket/key`。
- 损坏对象：先做一个内容以 `1000;chunk-signature=`、64 位十六进制、`\r\n` 开头的文件，再 `mc cp` 上去。
- 取对象的 ETag：`mc stat alias/bucket/key`，或者从扫描结果行的第三个字段取。
- 列出桶里全部对象：`mc ls --recursive alias/bucket`。

运行目录的名字只精确到秒，例如 `out_20261222_103000`。同一秒内启动的两次运行会写进同一个目录，后一次还会清掉前一次的结果文件。连续执行多条命令时（脚本里很常见），要给每个用例各配一份配置，把 `output_dir` 和 `backup_output_dir` 设成不同的路径。

多段对象的逐段检查（`multipart_check_mode: 1`）依赖存储的一个私有接口，minio 上测不了，不在本指南范围内。

## 2. 三条命令

### 命令 1：批量扫描（list + check）

```bash
./chunked_check_tool -c config.yaml            # 配置里的全部桶
./chunked_check_tool -c config.yaml -bkt bucket-a   # 只扫这一个桶
```

做什么：按 accounts 的顺序逐个桶处理，边列举边检查。普通对象读开头 256 字节（命中签名头即损坏），必要时再读尾部 128 字节查 trailer 标记。多段对象默认不逐段检查，记入 `mp.txt`；`multipart_check_mode: 1` 时按分段边界逐段探测。

结果在哪：`output_dir` 加时间戳，如 `out_20261220_103000/`。运行目录自己有 `run.log`、`prefix.txt`（这次运行用的前缀，不带 `-prefix` 时为空，即整个桶）、`ownerIds.txt`（owner 列表）。每个桶的结果在 `out_.../<桶名>/`：

- `<owner>/corrupted_objects.txt`：查出的损坏普通对象
- `<owner>/ok_objects.txt`：检查正常的普通对象（`is_success_log: true` 时才有）
- `<owner>/mp.txt`：未校验的多段对象
- `check_failed.txt`、`mp_check_failed.txt`：检查时请求失败的对象（根目录）
- `list_checkpoint.txt`：列举进度，空文件表示列举做完

怎么算成功：退出码 0。`run.log` 里有 `=== accounts ===`，每个桶一行 `bucket=X scan ok <一串数字>`，最后一行 `buckets=N ok=A not_ok=B`。有桶失败或没做完时退出码 1。

### 命令 2：批量备份

```bash
./chunked_check_tool -c config.yaml -backup-dir out_20261220_103000
./chunked_check_tool -c config.yaml -bkt bucket-a -backup-dir out_20261220_103000
```

做什么：参数是命令 1 产出的扫描运行目录。配置里设了 `create_backup_bucket: true` 时，工具先确认每个桶的备份桶存在：对备份桶发一次 HEAD，存储回答 404（桶不存在）就创建它；存储拒绝时整次运行停下，不写任何文件。然后：

1. 给每个桶把扫描查出的损坏对象行合并成它自己的清单 `backup_list.txt`。所有桶的清单都合并完，才开始备份第一个桶。之后不再读扫描目录。
2. 逐个桶备份。每个桶开始之前，把整份清单归档上传到它自己的备份桶的 `.backup_lists/` 前缀下。
3. 备份一个对象：HEAD 取当前的 ETag，和清单行里的 ETag 比较。不一样就把这一行记进 `mismatch.txt`，不备份。一样就读源对象的标签（HEAD 报了标签个数才读）和访问权限，把对象按字节传到备份桶，上传时带上源对象的八项内容信息（内容类型、缓存策略等）和标签，再比较一次两边的 ETag，一样就把访问权限原样写到备份对象上、记 `backup_ok.txt`，不一样记 `backup_failed.txt`。请求出错也记 `backup_failed.txt`，`backup_failed.log` 里的 `stage` 说明是哪一步（head、tags、acl、upload、etag、acl_write）。工具不检查内容是否损坏，是否损坏在扫描阶段已经判定。

结果在哪：`backup_output_dir` 加时间戳，如 `backup_out_20261220_110000/`。每个桶一个子目录，里面有：

- `backup_list.txt`：这个桶要备份的行
- `backup_checkpoint.txt`：行号进度，表示清单的第 1 行到这一行都处理完了
- `backup_ok.txt`、`backup_failed.txt`、`mismatch.txt`、`parse_failed.txt`
- `run.log`：这个桶自己的日志

运行目录的 `run.log` 第一行是 `=== backup accounts ===`，最后几行是按账户分组的汇总，最后一行是 `buckets=N ok=A not_ok=B scan_unfinished=K`。

怎么算成功：每个桶清单里的行都处理完、没有失败的行，退出码 0；否则退出码 1，用命令 3 补完。

三种不出现在正常流程里的桶状态：

- `bucket=X not_backed_up err=...`：存储拒绝了请求（例如凭证错误），或者配置里没有这个桶的备份桶。
- `bucket=X scan not finished: ...`：备份时这个桶的扫描还没做完。备份照常进行，退出码不变，汇总最后一行的 `scan_unfinished` 是这种桶的个数。等扫描做完后，要用 `-bkt X -backup-dir <扫描目录>` 再备份一次。
- `bucket=X stopped err=...`：没有一个节点应答（一次执行的第一个桶要求每个节点都应答），或者本地的文件读不出、写不进。整次运行停下，没有汇总。
- 桶自己的 `run.log` 里的 `preflight: endpoint <地址> failed ...; bucket X goes on: A of B endpoints answer`：一个节点不应答，但另一个节点应答，所以继续处理这个桶。它只出现在一次执行的第一个桶之后。绑定在坏节点上的 worker 会失败并慢下来，轮到它们的行留在失败文件里，等节点恢复后用 `-resume-dir` 重试。

### 命令 3：补完（-resume-dir）

```bash
./chunked_check_tool -c config.yaml -resume-dir out_20261220_103000          # 扫描运行
./chunked_check_tool -c config.yaml -resume-dir backup_out_20261220_110000   # 备份运行
```

做什么：参数是上一次运行的目录，工具按目录里 `run.log` 的第一行分辨是哪一种运行。重复执行同一条命令，直到退出码为 0。

扫描运行，对每个没做完的桶，一次执行按顺序做这几件事：

1. 列举没做完的，从 `list_checkpoint.txt` 接着列。进度文件读不出来的，删掉旧的结果，从头扫描。
2. 没有「做到一半的重查」，而 `check_failed.txt` 或 `mp_check_failed.txt` 有行时，开始新一轮重查：把失败文件里的行写成这一轮的清单 `check_list.txt`，再删除这两个失败文件。
3. 续传列举。这一步里新出现的检查失败写进新的 `check_failed.txt`，要等下一次执行才重查。
4. 有做到一半的或刚开始的重查，就做它：从 `check_checkpoint.txt` 记的行号的下一行开始查。清单 `check_list.txt` 在这个过程中不改写。

备份运行，对每个桶按顺序看第一个符合的情况：

1. 行号小于清单的行数：上次做到一半被杀，接着做。从行号的下一行开始，`backup_list.txt` 不改写。动手之前 `run.log` 里有一行 `bucket=X backup: go on from row <N>`。
2. 行都做完了，`backup_failed.txt` 有行：重试一轮。把 `backup_failed.txt` 里的行写成新的 `backup_list.txt`，删除 `backup_failed.txt` 和旧的行号记录，从第 1 行做。动手之前有一行 `bucket=X backup: new round from backup_failed.txt`。
3. 行都做完了，失败文件是空的或者不存在：做完了，记 `bucket=X skipped`，它的文件不动。

每次执行、每个桶最多往前做一轮。续传和重试不在同一次执行里：接着做完之后，如果失败文件里还有以前的行，这个桶记 `failed`，要再执行一次才会重试。

怎么算成功：退出码 0。扫描运行的 `run.log` 最后一行是 `buckets=N ok=A not_ok=B`，备份运行是 `buckets=N ok=A not_ok=B scan_unfinished=0`。做过的桶（`ok` 和 `skipped`）都算在 A 里。续跑之前确认上一次的进程已经退出。

## 3. 怎么模拟「做到一半被杀」

真实的 kill 不容易停在想要的位置。除了扫描的列举之外，都可以先让一次真实的运行留下目录，再改动其中的一两个文件来模拟。

| 要模拟的状态 | 怎么做 |
|---|---|
| 备份做到一半被杀 | 在备份运行目录的桶目录里：`backup_list.txt` 有 N 行（N 至少为 2），把 `backup_checkpoint.txt` 的内容改成一个小于 N 的行号，例如 `1`；删掉 `backup_failed.txt`（如果有的话） |
| 备份做完了，有失败的行 | `backup_checkpoint.txt` 的内容等于清单的行数；往 `backup_failed.txt` 里放一行 |
| 重查做到一半被杀 | 在扫描运行目录的桶目录里：`list_checkpoint.txt` 是空文件；`check_list.txt` 有 N 行（从 `ok_objects.txt` 里取两行即可）；`check_checkpoint.txt` 的内容是小于 N 的行号；`check_failed.txt` 不存在或者为空 |
| 扫描的列举做到一半被杀 | 真实地杀：桶里放几千个小对象，把 `check_concurrency` 调小（例如 2），扫描开始几秒后 `kill -9 <进程号>`。`list_checkpoint.txt` 不是空文件，说明停在了中途；如果已经是空文件，说明扫描已经做完，要更早地杀 |

模拟用的目录要来自一次真实的运行，不要手工创建 `run.log`、`prefix.txt` 这些文件：工具靠它们认出这是一个运行的目录，以及当初用的前缀。

往失败文件里放一行的方法，以 `check_failed.txt` 为例：

```bash
printf 'bucket-a\x1fsome/key\x1f<32位小写十六进制的ETag>\x1f_unknown\n' >> out_<时间戳>/bucket-a/check_failed.txt
```

行里的 key 和 ETag 要和一个真实存在的对象一致，用 `mc stat` 或者扫描结果行里取。想让这一行一直失败，就把 key 写成一个不存在的对象。桶名要写正在处理的这个桶：写成别的桶的桶名时，这一行被当作坏行记进 `parse_failed.txt`，不会被重查。

## 4. 测试用例

2026-12-22 在本地 minio 上按这些用例执行过一遍，全部符合期望（C12 是用一个转发进程当第二个地址验证的）。

### A. 基本流程

**A1 扫描。** 准备：桶里放 5 个正常对象和 1 个损坏对象。操作：命令 1。期望：

- 退出码 0。
- `corrupted_objects.txt` 恰好 1 行，`ok_objects.txt` 恰好 5 行。
- `list_checkpoint.txt` 是空文件。
- `run.log` 里有 `bucket=X scan ok`，最后一行是 `buckets=N ok=N not_ok=0`。

**A2 备份。** 准备：A1 的扫描目录。操作：命令 2。期望：

- 退出码 0。
- 备份桶里去掉 `.backup_lists/` 前缀后，恰好是那 1 个损坏对象，它的 ETag 和字节与源对象相同（`mc cat` 两边后用 `cmp` 比较）。
- 备份对象带着源对象的内容信息和标签：用 `mc stat` 看两边，内容信息（Content-Type、Cache-Control、Content-Disposition、Content-Encoding、Content-Language、Expires、Website-Redirect-Location 和 `x-amz-meta-*`）逐项相同；`Date` 是对象的最后修改时间，备份是一次新的上传，两边一定不同，不要比较它。源对象有标签时，备份对象有相同的标签（`mc tag list`）。想在 A2 里看到标签，可以在扫描之后给源对象加上标签再备份，例如 `mc tag set alias/bucket/key "env=prod"`——加标签不改对象的字节和 ETag，不会让这一行变成 mismatch。
- 访问权限在本地 minio 上看不出来：这版 `mc`（RELEASE.2025-08-13）没有 `acl` 命令，没法用它看；minio 接受写访问权限的请求但不生效（2026-12-24 实测），所以备份对象的访问权限还是 minio 的默认值。备份照常记 `backup_ok.txt`，这不是工具的失败。
- 工具在写完访问权限之后把备份对象的元数据读回来核对（`verify_backup_metadata` 默认开）：内容信息、标签、访问权限都对得上才写 `backup_ok.txt`；对不上的行在 `backup_failed.txt` 里，`backup_failed.log` 里是 `stage=verify`。本地 minio 上访问权限两边都是 minio 的默认值，所以照样通过。这条核对没有在私有存储上跑过：在私有存储上第一次备份时先拿一个小清单试，看 `backup_failed.log` 里有没有 `stage=verify`。
- 桶目录里 `backup_list.txt`、`backup_ok.txt` 各 1 行，`backup_checkpoint.txt` 的内容是 `1`。
- 备份桶的 `.backup_lists/` 下有 1 份清单，内容与 `backup_list.txt` 相同。
- `run.log` 最后一行是 `buckets=N ok=N not_ok=0 scan_unfinished=0`。
- 再执行一次命令 3：每个桶都是 `bucket=X skipped`，`.backup_lists/` 下仍是 1 份。

**A3 只处理一个桶。** 准备：配置里至少两个桶，都完成过扫描。操作：命令 2 带 `-bkt X`。期望：`run.log` 里只有 X 的行；运行目录里只有 X 的子目录；另一个备份桶里没有任何对象。

**A4 退出码和汇总一致。** 每个用例结束时核对：最后一行里 `not_ok` 大于 0 时退出码是 1，等于 0 时是 0。

### B. 扫描运行的补完

**B1 列举做到一半被杀后接着扫。** 准备：按第 3 节的方法杀在列举途中。操作：命令 3，重复到退出码 0。期望：

- 第一次补完的 `run.log` 里有 `bucket=X listing: go on from list_checkpoint.txt`。
- 结束后 `list_checkpoint.txt` 是空文件。
- 桶里只放普通对象时，`ok_objects.txt` 和 `corrupted_objects.txt` 里的 key 去重后，等于桶里全部对象的 key。
- 再执行一次命令 3，这个桶是 `bucket=X skipped`。

**B2 检查失败的对象重查一轮。** 准备：一次做完的扫描；往 `check_failed.txt` 里放一行，对象真实存在。操作：命令 3。期望：

- `run.log` 里有 `bucket=X checking: new round from check_failed.txt and mp_check_failed.txt`，没有 `listing:` 的行。
- 结果行是 `bucket=X recheck ok`，其中有 `read=1`。
- `check_failed.txt` 是空文件或者不存在，退出码 0。
- `_unknown/ok_objects.txt` 里有这个对象。

**B3 一直失败的对象。** 准备：同 B2，但行里的 key 不存在。操作：命令 3 两次。期望：每次的结果行都是 `bucket=X recheck failed`，其中有 `check_failed=1`；`check_failed.txt` 里一直有这一行；退出码一直是 1。

**B4 重查做到一半被杀后接着查。** 准备：按第 3 节模拟「重查做到一半」，`check_list.txt` 2 行，`check_checkpoint.txt` 是 `1`。操作：命令 3。期望：

- `run.log` 里有 `bucket=X checking: go on with the round in progress`，没有 `listing:` 的行。
- 结果行里有 `read=1`，只查了第二行。
- `check_list.txt` 还是原来的 2 行，文件内容和修改时间都与执行前相同。
- `check_checkpoint.txt` 的内容是 `2`。

**B5 运行开始后加进 accounts 的桶。** 准备：一次做完的扫描；往 `accounts` 里加一个新桶 Y。操作：命令 3。期望：

- `run.log` 里有 `bucket=Y listing: from the beginning` 和 `bucket=Y scan ok`。
- 原来的桶都是 `bucket=X skipped`。
- 运行目录下多了 `Y` 的子目录。
- 反过来，从 `accounts` 里去掉一个桶之后再执行命令 3，`run.log` 里没有这个桶的任何行。

**B6 进度文件读不出来。** 准备：一次做完的扫描；把某个桶的 `list_checkpoint.txt` 的内容改成 `done\x1fx`。操作：命令 3。期望：

- `run.log` 里有 `bucket=X listing: from the beginning`。
- 这个桶自己的 `run.log` 里有一行以 `list_checkpoint.txt is not used to go on with` 开头。
- 旧的结果被清除，对象被重新扫描一遍，退出码 0。

### C. 备份运行

**C1 备份做到一半被杀后接着做。** 准备：一个有 3 个损坏对象的桶完成过备份；按第 3 节模拟「备份做到一半」，行号记录改成 `1`。操作：命令 3。期望：

- `run.log` 里有 `bucket=X backup: go on from row 2`。
- 结果行是 `bucket=X backup ok`，其中有 `read=2 backup_ok=2`。
- `backup_list.txt` 还是原来的 3 行，文件内容和修改时间都与执行前相同。
- `backup_checkpoint.txt` 的内容是 `3`。
- 这个桶自己的 `run.log` 里有一行 `backup: list ...: 3 rows, 1 handled before this run, 2 rows to back up`。
- 备份桶里 3 个对象都在；`.backup_lists/` 下多了一份，内容是这 3 行的清单。

**C2 失败的行重试一轮。** 准备：一次做完的备份；`backup_checkpoint.txt` 等于清单的行数；往 `backup_failed.txt` 里放一行真实存在的对象。操作：命令 3。期望：

- `run.log` 里有 `bucket=X backup: new round from backup_failed.txt`。
- `backup_list.txt` 变成这一行，`backup_failed.txt` 是空文件，`backup_checkpoint.txt` 的内容是 `1`。
- 退出码 0。

**C3 一直失败的行。** 准备：同 C2，但行里的对象不存在。操作：命令 3 两次。期望：每次的结果行都是 `bucket=X backup failed`，其中有 `backup_failed=1`；`backup_failed.txt` 里一直有这一行；退出码一直是 1。

**C4 接着做完之后，要再执行一次才重试。** 准备：3 行的清单；`backup_checkpoint.txt` 是 `2`；`backup_failed.txt` 里放着第 1 行对象的行。操作：命令 3 两次。期望：

- 第一次：有 `bucket=X backup: go on from row 3`；结果行是 `bucket=X backup failed`，其中有 `read=1 backup_ok=1 backup_failed=0`；退出码 1。
- 第二次：有 `bucket=X backup: new round from backup_failed.txt`；第 1 行的对象被重试；通过后是 `bucket=X backup ok`，退出码 0。

**C5 没有备份桶的桶。** 准备：从 `backup_buckets` 里去掉桶 X。操作：命令 2，然后改回配置，执行命令 3。期望：

- 命令 2：`run.log` 里有 `bucket=X not_backed_up err=`，退出码 1。X 的目录里有 `backup_list.txt`，没有 `backup_ok.txt`。
- 命令 3：有 `bucket=X backup: go on from row 1`，没有失败时是 `bucket=X backup ok`。

**C6 扫描没做完就备份。** 准备：扫描目录里桶 X 的 `list_checkpoint.txt` 不是空文件，同时 X 已经有损坏对象的记录。操作：命令 2。期望：

- `run.log` 里有以 `bucket=X scan not finished: the listing of its scan is not done` 开头的行。
- 已记录的损坏对象照常被备份。
- 最后一行是 `buckets=N ok=N not_ok=0 scan_unfinished=1`，退出码 0。

**C7 有桶没有清单时拒绝补完。** 准备：一次做完的备份运行；往 `accounts` 和 `backup_buckets` 里加一个新桶 Y。操作：命令 3。期望：

- 退出码 1。
- 报错以 `-resume-dir ...: bucket Y has no backup_list.txt` 开头，同时给出两条命令：一条是 `-backup-dir <扫描目录>`，一条是 `-bkt Y -backup-dir <扫描目录>`。
- 运行目录里的文件都没有被改动。
- 之后执行 `-bkt Y -backup-dir <扫描目录>`：产生一个新的运行目录，只备份 Y。

**C8 存储拒绝访问。** 准备：把配置里的 `sk` 改错。操作：命令 2。期望：每个桶都是 `bucket=X not_backed_up err=`，报错里带着 HTTP 状态码 403，退出码 1。把 `sk` 改回后执行命令 3，每个桶都是 `bucket=X backup: go on from row 1`。

**C9 备份桶不存在时自动创建。** 准备：配置里设 `create_backup_bucket: true`，`backup_buckets` 里给桶 X 配一个还不存在的备份桶。操作：命令 2。期望：

- `run.log` 里在 `bucket=X start` 之前有一行 `bucket=X backup bucket <备份桶> was not there and was created`。
- 备份桶被创建，里面有备份的对象和 `.backup_lists/` 下的清单。
- 退出码 0。再执行一次命令 3，这个桶是 `bucket=X skipped`，没有「was created」的行。

**C10 默认不创建备份桶。** 准备：同 C9，但配置里不设 `create_backup_bucket`。操作：命令 2。期望：备份桶没有被创建；`run.log` 里有 `bucket=X not_backed_up err=`，报错里带着 404；退出码 1。

**C11 存储拒绝建桶时停下。** 准备：设 `create_backup_bucket: true`，备份桶名用一个存储不接受的名字，例如含大写字母的 `Bad-Name`。操作：命令 2。期望：退出码 1；`run.log` 里有 `bucket=X stopped err=`，报错里带着备份桶的名字；运行目录里没有 `backup_list.txt`，备份桶也没有被创建。

**C12 运行中途一个节点挂掉。** 准备：`endpoints` 里写两个地址，指向同一个存储。第一个直接写存储的地址；第二个通过一个转发进程，例如 `socat TCP-LISTEN:9112,fork TCP:127.0.0.1:9110 &`，然后写 `127.0.0.1:9112`。配置里设 `check_concurrency: 1`，并且第一个桶里放几千个较大的对象，让第一个桶备份足够长的时间。操作分两次：

1. 转发进程在运行中途被结束：命令 2 开始后，趁第一个桶还没备份完，结束 socat 进程。
2. 转发进程在开始前就已经不在：先结束 socat 进程，再执行命令 2。

期望：

- 第 1 次：运行不停下，后面的桶照常备份，结果是 `bucket=X backup ok`。从第二个桶开始，每个桶自己的 `run.log` 里有一行 `preflight: endpoint 127.0.0.1:9112 failed`；第一个桶的 `run.log` 里没有这一行。
- 第 2 次：运行停下，退出码 1，`run.log` 里有 `bucket=<第一个桶> stopped err=preflight: endpoint 127.0.0.1:9112 failed`。
- 两次的对比说明：一次执行的第一个桶要求每个节点都正常，之后的桶有一个节点正常就继续。

### D. 被杀留下的半行

进程被杀时，结果文件的最后一行可能只写了一半。之后恢复的那次执行往这个文件里写内容之前，会先补一个换行，所以半行自己占一行，不会和后面的行连在一起。

**D1 半行在文件的最后。** 准备：在扫描目录的 `<桶>/<owner>/corrupted_objects.txt` 末尾追加半行，不加换行，例如 `bucket-a\x1fsome/ke`。操作：命令 2。期望：

- 这半行不在 `backup_list.txt` 里，其余对象照常备份，退出码 0。
- 这个桶自己的 `run.log` 里有一行，包含 `corrupted_objects.txt ends with a torn row`。

**D2 半行后面已经有完整的行。** 准备：`corrupted_objects.txt` 里依次放对象 a 的完整行、一个自己占一行的半行（以换行结尾）、对象 b 的完整行。操作：命令 2。期望：

- a 和 b 都被备份。
- `parse_failed.txt` 的内容是那个半行，结果行里有 `parse_failed=1`。
- 退出码 0。

**D3 真实的被杀之后没有连起来的行。** 准备：桶里放几万个损坏对象，让同一个 owner 的 `corrupted_objects.txt` 写得很快（每 3 秒超过约 280 行）。扫描途中 `kill -9`，再用命令 3 补完。操作：

```bash
grep -a -v $'^bucket-a\x1f' out_<时间戳>/bucket-a/*/corrupted_*.txt | grep -c $'bucket-a\x1f'
```

期望：结果是 0，也就是没有任何一行「不以桶名开头，却在后面含有桶名加分隔符」。这样的行是半行和它后面的行连在了一起。被杀留下的半行自己占一行，它不以桶名加分隔符开头，也不含有它，所以不算在内。半行也可能在桶名中间就被切断，例如只剩 `bucket`，所以不能只查找「一行里出现两次桶名」。

## 5. 已知行为，不要当作缺陷

- 续跑或重查之后，结果文件里可能有重复的行，同一个对象出现两次。
- 每次备份一个桶之前都会往备份桶的 `.backup_lists/` 前缀上传一份清单。比对备份桶里的对象时要排除这个前缀。
- 被 kill -9 时，备份桶里会留下没完成的 multipart upload，普通的 LIST 看不到。
- 备份运行里，接着做完的那次执行可能记 `failed`，而结果行里是 `backup_failed=0`（见 C4）。
- 半行被抄进清单后，备份时进 `parse_failed.txt`，所以被杀过之后 `parse_failed` 可能不为 0（见 D2）。
- 对象已经被删除时，每一轮重试都会失败。
- 整机断电或系统崩溃时，可能留下「新清单加旧行号记录」，让下一次执行跳过一些行。这是已知的限制，留待以后改进，不在测试范围内。

## 6. 最近的改动和对应的用例

| 改动 | 提交 | 对应的用例 |
|---|---|---|
| 被杀留下的半行不再和后面的行连在一起 | `4591a44` | D1、D2、D3 |
| 接着做的时候不再改写清单，行号沿用原来的编号 | `4ee4504` | B4、C1 |
| 有桶没有清单时，补完的报错区分两种情况并各给一条命令 | `2ac39f1` | C7 |
| 运行开始后加进 accounts 的桶，补完时从头扫描 | `8a1bec6` | B5 |
| 补完不需要设置 `output_dir_timestamp: false` | `f10e32a` | A2、B1、C1（都用默认配置） |
| 备份桶不存在时可以自动创建，由 `create_backup_bucket` 控制，默认关闭 | `feb17e2` | C9、C10、C11 |
| 一次执行的第一个桶要求所有节点都正常，之后的桶有一个节点正常就继续 | `9acf806` | C12 |
| 备份对象带上源对象的八项内容信息、标签和访问权限 | `fae8782` | A2 |
