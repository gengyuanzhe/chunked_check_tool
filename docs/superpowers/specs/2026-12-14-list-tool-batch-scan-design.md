# delete_marker_list_tool 批量扫描设计文档（2026-12-14）

## 1. 要解决的事

现在扫一个桶要一条命令：`delete_marker_list_tool -c config.yaml -bkt 桶名`。密钥写在配置文件里，一次只能放一组。要扫 20 个桶，就要改 20 次配置、执行 20 条命令，哪个桶没扫完也要自己记着。

这次改成：把多个账户和它们的桶写在一份配置里，运行一次，工具按顺序把每个桶扫完。某个桶失败不影响其他桶，没扫完的桶用一条命令补扫。

下面的例子都假设有两个账户：账户 1 有 ab、cd、ef 三个桶，账户 2 有 gh 一个桶。

## 2. 这次不做的事

- **单个桶的断点续传。** 工具不记录一个桶内部扫到了哪里。扫描中途被打断的桶，补扫时从头扫。`chunked_check_tool` 的 `-resume-list` 以后再考虑搬过来。
- **自动查询账户下有哪些桶。** 桶名由使用者写在配置里。
- **自动重试。** 什么时候补扫由使用者决定。
- **核对和删除。** 这次只改扫描工具。`delete_marker_cleanup_tool` 在看过扫描结果之后照常使用，不改。
- **扫描逻辑。** 怎么列举、怎么翻页、结果文件每一行怎么写，都不改。

## 3. 考虑过的做法

- **写一个脚本，循环调用现在的工具。** 不用改代码，但要为每个桶准备一份配置，失败后还要自己把几轮结果合并，正是这次要去掉的重复劳动。
- **把扫描、核对、删除连成一步。** 从第二个桶开始，删除发生在使用者看到它的扫描结果之前。这次不做。
- **在扫描工具里加批量。** 扫描逻辑不变，在外面加一层「逐个桶执行」。选这个。

补扫有两种做法。一种是由使用者逐个桶重试，有几个失败的桶就执行几次命令，各次的结果还会分散在不同的时间戳目录里。另一种是一条命令补扫。选后者。

## 4. 配置

```yaml
endpoints:
  - 10.0.0.1:9000
accounts:
  - ak: <账户1的AK>
    sk: <账户1的SK>
    buckets: [ab, cd, ef]
  - ak: <账户2的AK>
    sk: <账户2的SK>
    buckets: [gh]
```

其他配置项（`list_type`、`max_keys`、`output_dir` 等）不变，对所有桶都一样。

- 原来写在最外层的 `ak`、`sk` 删掉，只保留 `accounts` 这种写法。
- 只有一个账户、一个桶时，`accounts` 里写一项，`buckets` 里写一个桶名。
- 启动时检查下面三种情况，有问题就报错，一个桶也不扫：
  - `accounts` 为空，或者某一项的 `ak`、`sk`、`buckets` 没填。
  - 同一个桶名出现在两个账户里。每个桶的结果放在以桶名命名的目录里，重名会让两组密钥的结果混在一起。
  - 桶名里有 `/` 或 `\`，或者桶名是 `.`、`..`。这样的名字不能当目录名。

## 5. 命令

```
# 扫描配置里的所有桶
./delete_marker_list_tool -c config.yaml

# 只扫其中一个桶
./delete_marker_list_tool -c config.yaml -bkt cd

# 补扫：把 out_20261214_103000 这个目录里没扫完的桶扫完
./delete_marker_list_tool -c config.yaml -resume-dir out_20261214_103000
```

- **`-bkt 桶名`**：只处理这一个桶，桶名要在配置里。不给就处理所有桶。
- **`-prefix 前缀`**：每个桶都从这个前缀开始扫，和现在一样。不能和 `-resume-dir` 一起用。
- **`-retry 文件`**：只从一个 `list_failed.txt` 接着扫，和现在一样。这个文件只属于一个桶，所以必须同时用 `-bkt` 指明是哪个桶。现在的命令本来就要带 `-bkt`。
- **`-resume-dir 目录`**（新增）：补扫。不能和 `-prefix`、`-retry` 一起用。可以和 `-bkt` 一起用，只补这一个桶。工具靠目录里的 `run.log` 中有账户列表来认一次运行的目录；给成别的目录会报错，包括某个桶自己的目录，它里面也有 `run.log`。

## 6. 输出目录

每次运行一个目录，目录名和现在一样，是 `output_dir` 加时间戳。每个桶有自己的子目录，里面的文件和现在扫一个桶时一样，多了一个 `scan_status.txt`。

```
out_20261214_103000/
├── run.log               # 整批的记录
├── ab/
│   ├── delete_markers.txt
│   ├── run.log
│   ├── list_failed.log
│   └── scan_status.txt
├── cd/
├── ef/
└── gh/
```

`scan_status.txt` 里只有一个词，在这个桶这一轮的扫描正常结束时写入，并且写在结果文件全部写到磁盘之后：

- **`ok`**：扫完了，没有失败的列举请求。
- **`failed`**：扫完了，但有列举请求失败。失败的位置在同目录的 `list_failed.txt` 里。
- **文件不存在**：这一轮没有正常扫完。可能是扫描前的检查没通过，也可能是扫描中途进程被打断。

整批的 `run.log` 记录每个账户（`sk` 显示为 `***`），以及每个桶的开始时间和结束时的结果。每一行以时间开头，格式是 `2006/01/02 15:04:05`，后面固定写成 `名字=值`。例如：

```
2026/12/14 10:30:00 === accounts ===
2026/12/14 10:30:00 account=0 ak=<账户1的AK> sk=*** buckets=[ab, cd, ef]
2026/12/14 10:30:01 bucket=ab start
2026/12/14 10:30:01 bucket=ab versioning=Enabled
2026/12/14 10:35:20 bucket=ab done scanned=124134 versions=120000 common_prefixes=3456 delete_markers=678 list_failed=0 total_sec=199.00
2026/12/14 10:35:20 bucket=cd start
2026/12/14 10:35:21 bucket=cd not_scanned err=operation error S3: HeadBucket, https response error StatusCode: 404
2026/12/14 10:35:21 bucket=ef start
2026/12/14 10:35:21 bucket=ef versioning=Enabled
2026/12/14 11:02:05 bucket=ef failed scanned=2000000 versions=1000000 common_prefixes=998988 delete_markers=12 list_failed=12 total_sec=1604.00
2026/12/14 11:02:05 === batch summary ===
2026/12/14 11:02:05 bucket=ab ok scanned=124134 versions=120000 common_prefixes=3456 delete_markers=678 list_failed=0 total_sec=199.00
2026/12/14 11:02:05 bucket=cd not_scanned err=operation error S3: HeadBucket, https response error StatusCode: 404
2026/12/14 11:02:05 bucket=ef failed scanned=2000000 versions=1000000 common_prefixes=998988 delete_markers=12 list_failed=12 total_sec=1604.00
2026/12/14 11:02:05 buckets=3 ok=1 not_ok=2
```

每个桶扫完时的那一行（`done`，或者有列举请求失败时的 `failed`）和汇总里的那一行，都带着这个桶自己汇总里的六个数字：`scanned`、`versions`、`common_prefixes`、`delete_markers`、`list_failed`、`total_sec`，和它目录下 `run.log` 里 `=== summary ===` 那一块相同。没扫成的桶在汇总里带着原因（用户 2026-12-15 定）。补扫时跳过的桶记为 `bucket=<桶名> skipped`。错误信息里的换行换成空格，保证一条记录只占一行。

## 7. 运行过程

对配置里的每个桶（或者 `-bkt` 指定的那一个），依次做下面四件事。一个桶做完，才开始下一个：

1. 用这个桶所属账户的 AK、SK 建立连接，检查桶能不能访问。
2. 扫描，过程和现在扫一个桶完全一样，结果写进这个桶的子目录。
3. 结果文件全部写到磁盘之后，写 `scan_status.txt`。
4. 在整批的 `run.log` 里记下结果。

全部做完后，只要有一个桶不是 `ok`，进程就以退出码 1 结束，并且报出一个错误，写明有几个桶没扫完，以及补扫的命令。全部是 `ok` 才是 0。

## 8. 失败时怎么办

- **扫描前的检查没通过**（比如密钥写错、桶名写错）：这个桶什么都没扫。整批的 `run.log` 记下「没扫成」和原因，接着扫下一个桶。
- **扫描途中有列举请求失败**：和现在一样，失败的位置记进这个桶的 `list_failed.txt`，已经扫到的删除标记保留。这个桶记为 `failed`，接着扫下一个桶。
- **存储地址连不上**（检查桶时没有得到任何 HTTP 应答）：每个桶都会遇到同样的问题，所以整批停下并报错，和现在一样。
- **列举没能开始**（例如 mode 1 下给了多个起点）：整批停下并报错。这个桶不写 `scan_status.txt`，它目录里的文件不动。
- **结果文件写不进去**（例如磁盘满了）：整批停下并报错。这个桶不会记为 `ok`：`scan_status.txt` 写的是 `ok`，就说明结果文件完整地写到了磁盘上。

## 9. 补扫

补扫以当前的配置为准，结果写回原来的目录。工具逐个桶查看 `scan_status.txt`：

- **`ok`**（ab）：跳过。
- **`failed`**（ef）：读出 `list_failed.txt` 里的 12 行，只从这 12 个位置往后扫，包括后面的页和这期间发现的子目录。补到的删除标记追加到 ef 原来的 `delete_markers.txt` 里。开始补之前，先删掉旧的 `list_failed.txt` 和 `scan_status.txt`，这样补扫结束后留下的只是这一轮新的失败。
- **文件不存在**（cd，以及中途被打断的桶）：从头扫。开始之前，先删掉这个桶目录里旧的 `delete_markers.txt` 和 `list_failed.txt`，免得旧的部分结果和新结果混在一起。

补扫结束后如果还有桶不是 `ok`，再执行一次同样的命令。同一个位置反复失败时，这个桶目录下的 `list_failed.log` 记着每次失败的原因。读出的位置在当前模式下没法开始时（mode 1 不能从多个位置开始），工具报错并停下，桶目录里的文件不动。

补扫途中进程又被打断的桶，下一次补扫时从头扫。

`scan_status.txt` 的内容不是 `ok` 也不是 `failed`（比如写到一半进程被杀），或者写的是 `failed` 但 `list_failed.txt` 不在了、或者是空文件，也按从头扫处理。

## 10. 和现在不一样的行为

- **结果文件多了一层目录。** 从 `out_20261214_103000/delete_markers.txt` 变成 `out_20261214_103000/ab/delete_markers.txt`。
- **配置里的 `ak`、`sk` 换成了 `accounts`。** 旧配置启动时报错。
- **`-bkt` 从必填变成可选。**
- **有列举请求失败时，退出码从 0 变成 1。**
- **不带 `-resume-dir` 重新运行时，每个桶都从头扫。** 扫描前会先删掉这个桶目录里旧的 `delete_markers.txt`、`list_failed.txt` 和 `scan_status.txt`。使用时间戳目录时，每次运行都是新目录，删不到旧东西。原来「设 `output_dir_timestamp: false`，让几轮结果追加到同一个文件」的做法不再需要，补扫改用 `-resume-dir`。
- **带 `-retry` 的运行是接着扫，不删旧结果**，和现在一样。补到的删除标记写进这次运行的目录：默认是新的时间戳目录，和上一轮的结果不在一个文件里；只有 `output_dir_timestamp: false` 时才追加在原来的 `delete_markers.txt` 后面。要让补到的结果落回原来的文件，用 `-resume-dir`。

## 11. 我拍板的决定（可以否决）

1. **保留 `-bkt`，作为「只扫这一个桶」的开关。** `-retry` 要指明是哪个桶，偶尔只扫一个桶时也用得上。
2. **每个桶的结果记在它自己目录里的 `scan_status.txt`，不另设整批的状态文件。** 查看某个桶时，在它的目录里就能看到结果。
3. **只要有一个桶不是 `ok`，退出码就是 1。** 这样外层的脚本可以发现这一批没有全部扫完。
4. **「存储地址连不上」整批停下，其他失败继续下一个桶。** 两者的区别是检查桶时有没有收到 HTTP 应答。
5. **补扫途中又被打断的桶，下一次从头扫。** 要做到接着扫，需要先有单个桶的断点续传。
6. **不带 `-resume-dir` 的运行，开始前删掉桶目录里的旧结果。** 不删的话，从头扫一遍的结果会和旧结果重复。

## 12. 留给实现者

- 代码放在 `main.go` 里还是新开一个文件，函数怎么拆分。
- 整批 `run.log` 里每一行的确切文字。
- 测试的名字和写法。可以照 `main_test.go` 的做法，用一个假的 S3 服务返回列举结果，不需要真的存储。

设计里写明的行为都要有测试：

- 按配置里的顺序扫每个桶，每个桶用的是自己账户的密钥。
- 每个桶的结果在自己的子目录里。
- 一个桶扫描前的检查没通过，后面的桶照常扫描。
- `scan_status.txt` 的三种情况：`ok`、`failed`、文件不存在。
- `-resume-dir` 的三种处理：`ok` 的桶跳过；`failed` 的桶从 `list_failed.txt` 接着扫并追加到原来的结果文件；没有 `scan_status.txt` 的桶从头扫，旧结果被删掉。
- 配置的三条检查。
- 退出码。
- 参数不能一起用的情况：`-resume-dir` 和 `-prefix`，`-resume-dir` 和 `-retry`，`-retry` 和 `-prefix`，`-retry` 没有 `-bkt`。

这次没有新增发往存储的请求种类，仍然只有检查桶和列举两种。

## 13. 工作量和要改的文档

工具代码约 400 行，测试约 400 行。这是读代码后的估计，没有实际写过。

要改的文档是 `delete_marker_list_tool` 下的 `README.md` 和 `AGENTS.md`。
