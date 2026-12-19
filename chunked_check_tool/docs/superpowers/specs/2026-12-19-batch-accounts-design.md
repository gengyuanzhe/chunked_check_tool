# chunked_check_tool 多账户逐桶扫描设计文档（2026-12-19）

这份文档只覆盖扫描（列举加检查）。重查和备份怎么处理多个桶，另外讨论，不在这份文档里。

## 1. 要解决的事

现在扫描一个桶要一条命令：`chunked_check_tool -c config.yaml -bkt 桶名`。密钥写在配置文件最外层，一次只能放一组。要扫描 20 个桶，就要准备 20 份配置、执行 20 条命令。哪个桶没扫完、哪个桶扫到一半被杀，也要自己记着，再对每个桶各执行一次重试或续跑。

这次改成：把多个账户和它们的桶写在一份配置里，运行一次，工具按顺序把每个桶扫完。没扫完的桶用一条命令补完，这条命令按每个桶自己的情况，接着扫、重试失败的部分，或者从头扫。

目标是在这个前提下尽量少改现有的代码：扫描一个桶的过程不变，新写的只有外面「逐个桶处理」和「补完时怎么判断」的部分。

下面的例子都假设有两个账户：账户 1 有 ab、cd、ef 三个桶，账户 2 有 gh 一个桶。

## 2. 这次不做的事

- **不改扫描一个桶的过程。** 怎么列举、怎么判断损坏、结果文件每一行怎么写、`list_checkpoint.txt` 怎么写，都不改。
- **不改多个桶的重查和备份怎么做。** 这是以后要讨论的。这次只保证它们处理单个桶时和现在的行为一样：`-check-file`、`-backup-file`、`-resume-check`、`-resume-backup` 必须和 `-bkt` 一起用，只处理这一个桶，用法和输出都和现在相同，结果照旧直接写在 `output_dir` 或 `backup_output_dir` 下面，不多一层桶目录。配置里的 `backup_bucket` 这次也不动。
- **不把扫描和备份连成一次运行。**
- **不自动查询账户下有哪些桶。** 桶名由使用者写在配置里。
- **补完命令不自己循环。** 每执行一次，每个没做完的桶只往前做一轮，新出现的失败留给下一次执行（见 8.1）。
- **不改 delete_marker_list_tool 和其他工具。**

## 3. 考虑过的做法

- **写一个脚本，循环调用现在的工具。** 不用改代码，但每个桶要一份配置，失败后还要自己判断哪个桶该重试、哪个该续跑。这正是这次要去掉的重复劳动。
- **把每个桶的扫描过程改成能同时处理多个桶。** 列举的 worker 现在只连一个账户、对应一个桶，`list_failed.txt` 的每一行也不带桶名。改这些要动扫描的核心代码和大量现有的测试。
- **扫描一个桶的过程不动，在外面加一层「逐个桶处理」。** 每个桶的结果放在运行目录下以桶名命名的子目录里，这个子目录和现在扫描一个桶的输出目录完全一样。选这个。

补完命令怎么知道一个桶做到了哪一步，有两种做法：

- **每个桶新增一个状态文件，扫描结束时写 `ok` 或 `failed`。** 要改扫描一个桶的代码，让它写这个文件。
- **不新增用来判断的文件，用每个桶目录里已有的文件判断。** 选这个，见 8.2。

## 4. 配置

```yaml
endpoints:
  - 10.0.0.1:9000
scheme: http

accounts:
  - ak: <账户1的AK>
    sk: <账户1的SK>
    buckets: [ab, cd, ef]
  - ak: <账户2的AK>
    sk: <账户2的SK>
    buckets: [gh]

output_dir: ./out
```

`accounts` 的写法和 delete_marker_list_tool 完全相同，两个工具可以共用一份配置。其他配置项（`list_concurrency`、`max_keys`、`list_checkpoint_interval_sec` 等）不变，对每个桶都一样。

原来写在最外层的 `ak`、`sk` 删掉。工具不做旧配置的兼容，旧配置启动时报错。

每次启动时检查下面三种情况，有问题就报错，一个桶也不处理：

- `accounts` 为空，或者某一项的 `ak`、`sk`、`buckets` 没填。
- 同一个桶名出现在两个账户里。每个桶的结果放在以桶名命名的目录里，重名会让两组密钥的结果混在一起。
- 桶名是 `.`、`..`，或者含有 `/`、`\`。这是工具自己的检查，SDK 不会拒绝这样的名字。桶名会被当作运行目录下的子目录名，这几种名字会让结果写到错误的目录里，例如 `..` 会让结果写到运行目录的上一层。

## 5. 命令

```
# 扫描配置里的所有桶
./chunked_check_tool -c config.yaml

# 只扫描一个桶，也可以指定前缀
./chunked_check_tool -c config.yaml -bkt cd [-prefix P]

# 补完一次扫描运行
./chunked_check_tool -c config.yaml -resume-dir out_20261219_103000
```

| 参数 | 说明 |
|---|---|
| `-c` | 配置文件，必填。 |
| `-bkt 桶名` | 从必填变成可选。给了就只处理这一个桶，它要在 `accounts` 里；不给就处理所有桶。 |
| `-prefix 前缀` | 可选。每个桶都从这个前缀开始扫描，和现在一样。不能和 `-resume-dir` 一起用。 |
| `-resume-dir 目录` | 新增。补完一次扫描运行，目录是那次运行的输出目录。可以和 `-bkt` 一起用，只补这一个桶。 |

原有的六个参数保留，行为不变，但都必须和 `-bkt` 一起用，只处理这一个桶：`-list-file`、`-check-file`、`-backup-file`、`-resume-list`、`-resume-check`、`-resume-backup`。处理这个桶时用的是它所属账户的密钥。

这些指定输入或目录的参数（`-list-file`、`-check-file`、`-backup-file`、`-resume-list`、`-resume-dir`、`-resume-check`、`-resume-backup`）一次只能给一个。

## 6. 输出目录

每次扫描运行一个目录，目录名是 `output_dir` 加时间戳，和现在一样。每个桶有自己的子目录，里面的文件和现在扫描一个桶时完全相同，没有新增文件。

```
out_20261219_103000/              # 一次扫描运行
├── run.log                       # 这次运行的记录
├── prefix.txt                    # 这次运行用的前缀，新增；没有给 -prefix 时是空文件
├── ab/
│   ├── run.log                   # 扫描 ab 时的记录，和现在一样
│   ├── list_failed.txt
│   ├── list_checkpoint.txt
│   ├── check_failed.txt
│   ├── mp_check_failed.txt
│   └── <ownerID>/ ...
├── cd/
└── ef/
```

补完时结果写回原来的运行目录，不新建带时间戳的目录。

`prefix.txt` 只在一次新的扫描运行开始时写，补完时不改它。补完时需要从头扫描的桶，按这个文件里的前缀扫描，和这次运行第一次执行时相同。`-resume-dir` 不能和 `-prefix` 一起用，前缀只从运行目录里读。

## 7. 扫描运行怎么处理桶

对配置里的每个桶（或者 `-bkt` 指定的那一个），依次做下面四件事。一个桶做完才开始下一个。处理第一个桶之前，先把这次运行用的前缀写进运行目录的 `prefix.txt`（没有给 `-prefix` 时写一个空文件）。

1. 在这次运行的 `run.log` 里记 `bucket=<桶名> start`。
2. 删除这个桶的子目录里上一次运行留下的结果文件（删哪些见 8.3）。使用时间戳目录时子目录是新的，删不到东西；只有 `output_dir_timestamp: false` 时里面才可能有旧的结果。
3. 用这个桶所属账户的密钥，检查每个节点上这个桶能不能访问（HEAD bucket，和现在的启动检查相同）。
4. 列举并检查，过程和现在完全相同。结束后在这次运行的 `run.log` 里记下结果，并带上这次扫描自己的汇总里的数字。

第 3 步的结果分三种：

- **存储应答了，并且允许访问**：开始扫描。
- **存储应答了，但是拒绝了**（403 密钥不对、404 桶不存在、5xx 等）：这个桶什么都没扫，记为 `not_scanned` 并写上原因，接着处理下一个桶。
- **存储没有应答**（连接不上、超时）：每个桶都会遇到同样的问题，所以整次运行停下并报错。

「存储应答过」和「没有应答」要由新写的外层来区分：现在的启动检查遇到第一个失败的节点就返回一个错误，不区分这两种情况。区分的办法是看错误里有没有 HTTP 状态码，有就是存储应答过（`checker.go` 里已经有取状态码的 `extractHTTPStatusCode`）。配置里有多个节点时，返回的错误只说明第一个失败的那个节点。

第 2 步放在第 3 步之前，是为了让「上一次运行的结果」不会被当成这一次的。如果先检查再删除，一个桶在检查时被拒绝，它目录里上一次运行留下的结果还在，补完时会被当成这一次已经做完。

## 8. 补完

### 8.1 每次执行做多少

**命令自己不循环。每执行一次，每个桶最多往前做一轮：**

- 上一轮做到一半被杀的，接着把那一轮做完。接着做不算重试。
- 上一轮正常结束但留下了失败的，把失败的那部分再做一遍。这是一次重试。
- 这一轮里新出现的失败，这次执行不再重试，留给下一次执行。

不让命令自己循环，是因为有的失败重试多少次都还在，例如对象已经被删，每次检查都返回 404。这样的桶永远不会变成 `ok`，要由使用者查看失败文件后决定怎么处理。

所以补完命令要重复执行，直到退出码为 0。

### 8.2 怎么判断一个桶做完了

不看 `run.log`，只看这个桶的目录里已有的文件。一个桶做完了要同时满足下面三条：

- **`list_checkpoint.txt` 是空文件。** 这个文件记的是「还没做完的目录」。一个目录要每一页都列举完、每一页上的每个对象都检查完，才会从文件里消失。所以它是空文件，就说明列举做完了，列出来的对象也都检查过了，而且结果已经写到磁盘：写这个文件之前，工具先把结果文件写到磁盘。
- **`check_failed.txt` 和 `mp_check_failed.txt` 都是空的，或者不存在。** 上一条说的「检查过了」包括检查失败的：某个对象的检查请求出错时，它也算处理完，它的结果行写进这两个文件之一。文件不存在也算做完：`mp_check_failed.txt` 只在 `multipart_check_mode: 1` 或重查时才会创建，默认配置下的扫描不会产生这个文件；只列举不检查时两个文件都没有。
- **没有做到一半的重查。** 重查是重新检查之前检查失败的对象，它有自己的两个文件：`check_list.txt` 是要重查的对象，`check_checkpoint.txt` 记做到了第几行。`check_checkpoint.txt` 里的行号小于 `check_list.txt` 的行数，就是有重查还没做完。

只列举不检查时（`is_check: false`），只看第一条。

`list_checkpoint.txt` 的另外两种状态：

| `list_checkpoint.txt` | 含义 | 补完时怎么做 |
|---|---|---|
| 不是空的 | 还有没做完的目录。可能是做到一半被杀，也可能是正常结束但有某一页列举失败 | 从这个文件接着扫 |
| 不存在 | 还没写出第一份进度记录就被杀了，或者这个桶还没开始扫描 | 从头扫描 |

文件不是空的时不需要区分「被杀」和「列举失败」：两种做法相同，列举失败的目录也在这个文件里，接着扫就会重新列到它。

文件不是空的、但内容读不出来（例如最后一行不完整）时，和不存在一样处理：从头扫描。

从头扫描的范围是运行目录里 `prefix.txt` 记的前缀，和这次运行第一次执行时相同。

### 8.3 对每个桶做什么

**第一步，判断是不是已经做完。** 8.2 的三条都满足，就在 `run.log` 里记 `bucket=<桶名> skipped`，不处理这个桶。这时还没有改动桶目录里的任何文件。

**第二步，决定列举怎么做。** 按下面顺序判断第一个符合的情况：

| 条件 | 列举怎么做 |
|---|---|
| `list_checkpoint.txt` 是空文件 | 列举已经做完，不用再列举 |
| `list_checkpoint.txt` 不是空的，并且能读出来 | 接着扫 |
| 其他情况（文件不存在，或者读不出来） | 从头扫描 |

从头扫描之前，先删掉这个桶目录里的旧结果：`list_failed.txt`、`list_checkpoint.txt`、`list_parse_failed.txt`、`parse_failed.txt`、`check_failed.txt`、`mp_check_failed.txt`、`check_list.txt`、`check_checkpoint.txt`，以及各个 owner 目录下的结果文件。`run.log` 和各个 `.log` 文件留着。这些结果会被这次扫描重新产生，不删的话旧的部分结果会和新结果混在一起。从头扫描之后这个桶就处理完了，这次执行不再重查。

**第三步，准备重查。** 没有做到一半的重查，而 `check_failed.txt` 或 `mp_check_failed.txt` 不是空的：把这两个文件里的行写进 `check_list.txt`，然后删除这两个文件。写 `check_list.txt` 必须用现有的 `putRunList`，它会同时删掉上一轮留下的 `check_checkpoint.txt`。这等于开始了一轮新的重查，要重查的对象就此固定下来，是「这次执行开始前就检查失败的那些」。

不能留下上一轮的 `check_checkpoint.txt`。上一轮正常结束时，它里面的行号等于上一轮清单的行数。新一轮的清单比这个行号短时，重查一开始就报错「checkpoint 超过了清单的行数」，而且每次执行都报同样的错；清单比这个行号长时，前面几行会被当成已经查过而跳过，而这些对象的失败记录已经删掉了，它们会从所有文件里消失，桶被错判成 `ok`。

**第四步，列举。** 按第二步的决定做。接着扫之前，先删除 `list_failed.txt`：它里面记的目录都在 `list_checkpoint.txt` 里，或者会在接着扫时被重新发现，接着扫会重新列到它们。不删的话，这一轮结束后文件里会混着上一轮的旧行，下一次执行会把它们再重试一遍。

**第五步，重查。** 有做到一半的重查（包括第三步刚开始的那一轮）就接着做它：从 `check_checkpoint.txt` 记的行号的下一行开始，没有这个文件时从第一行开始。

**第六步，看结果。** 8.2 的三条都满足时这个桶是 `ok`，否则是 `failed`。

**为什么第三步要在第四步之前。** 接着扫时新列出来的对象会被检查，其中可能有检查失败的，它们会写进 `check_failed.txt`。第三步先把这次执行开始前就失败的对象取走，第四步新出现的失败就不会在这次执行里被重查，符合「新出现的失败留给下一次执行」。

读取 `check_failed.txt` 和 `mp_check_failed.txt` 来写 `check_list.txt` 时，如果文件的最后一行没有换行符，说明它是被杀时写了一半的：丢掉这一行，并在 `run.log` 里记一行。

### 8.4 例子

第一次运行 `-c config.yaml`：

- ab：扫完，没有失败。
- cd：扫完，有 3 页列举失败、5 个对象检查失败。
- ef：扫到一半被杀。
- gh：检查桶时存储返回 404，没有扫描。

第二次运行 `-resume-dir out_20261219_103000`：

- ab：跳过。
- cd：把 5 个对象的行写进 `check_list.txt`，删除两个失败文件。然后从 `list_checkpoint.txt` 接着扫，也就是只重列那 3 页所在的目录。新列出来的对象里又有 2 个检查失败，写进新的 `check_failed.txt`。然后把之前那 5 个对象重查一遍，其中 4 个通过，1 个还是失败。这次执行结束后 `check_failed.txt` 里有 3 个对象：重列时新失败的 2 个，重查后仍失败的 1 个。它们留给下一次执行。
- ef：从 `list_checkpoint.txt` 接着扫。
- gh：再检查一次桶。这次通过了，从头扫描。

第二次运行的退出码是 1，因为 cd 还有检查失败。

第三次执行同一条命令：cd 的 `check_list.txt` 换成剩下的这 3 个对象，上一轮的 `check_checkpoint.txt` 被删掉，所以从第一行开始重查。假设这次 3 个都通过，cd 变成 `ok`。ab、ef、gh 都是跳过。这次退出码是 0。

### 8.5 被杀之后的几种情况

| 被杀的时刻 | 桶目录里留下什么 | 下一次执行怎么做 |
|---|---|---|
| 列举做到一半 | `list_checkpoint.txt` 不是空的 | 从它接着扫，最多重做一个快照间隔的工作 |
| 第一份进度记录还没写出来 | 没有 `list_checkpoint.txt` | 删掉旧的结果，从头扫描 |
| 列举做完之后，重查还没开始或做到一半 | `list_checkpoint.txt` 是空文件；有 `check_list.txt` | 不再列举，从 checkpoint 接着重查，没有 checkpoint 时从第一行开始 |
| 刚删掉 `list_failed.txt`，这一轮列举还没结束 | `list_checkpoint.txt` 不是空的 | 和第一行相同 |

## 9. 运行记录和退出码

这次运行的 `run.log` 在运行目录里，每一行以时间开头，格式是 `2006/01/02 15:04:05`，后面写成 `名字=值`：

```
2026/12/19 10:30:00 === accounts ===
2026/12/19 10:30:00 account=0 ak=<账户1的AK> sk=*** buckets=[ab, cd, ef]
2026/12/19 10:30:00 account=1 ak=<账户2的AK> sk=*** buckets=[gh]
2026/12/19 10:30:00 bucket=ab start
2026/12/19 10:33:20 bucket=ab scan ok list_all=124134 list_obj=124120 list_mp=14 list_calls=1300 get_calls=124134 ok_obj=124119 corrupt_obj=12 ok_mp=11 corrupt_mp=3 list_failed=0 list_parse_failed=0 check_failed=0 mp_check_failed=0 journal_snapshot_failed=0 total_sec=200.00
2026/12/19 10:33:20 bucket=cd start
2026/12/19 10:40:05 bucket=cd scan failed list_all=3012 list_obj=3010 list_mp=2 list_calls=12 get_calls=3012 ok_obj=3004 corrupt_obj=0 ok_mp=1 corrupt_mp=1 list_failed=3 list_parse_failed=0 check_failed=5 mp_check_failed=0 journal_snapshot_failed=0 total_sec=405.00
2026/12/19 10:40:05 bucket=ef start
2026/12/19 10:41:08 bucket=ef scan ok list_all=88000 list_obj=87000 list_mp=1000 list_calls=95 get_calls=88000 ok_obj=87000 corrupt_obj=0 ok_mp=1000 corrupt_mp=0 list_failed=0 list_parse_failed=0 check_failed=0 mp_check_failed=0 journal_snapshot_failed=0 total_sec=63.00
2026/12/19 10:41:08 bucket=gh start
2026/12/19 10:41:09 bucket=gh not_scanned err=operation error S3: HeadBucket, https response error StatusCode: 404
2026/12/19 10:41:09 === batch summary ===
2026/12/19 10:41:09 account=0 ak=<账户1的AK> sk=*** buckets=[ab, cd, ef]
2026/12/19 10:41:09 bucket=ab scan ok list_all=124134 list_obj=124120 list_mp=14 list_calls=1300 get_calls=124134 ok_obj=124119 corrupt_obj=12 ok_mp=11 corrupt_mp=3 list_failed=0 list_parse_failed=0 check_failed=0 mp_check_failed=0 journal_snapshot_failed=0 total_sec=200.00
2026/12/19 10:41:09 bucket=cd scan failed list_all=3012 list_obj=3010 list_mp=2 list_calls=12 get_calls=3012 ok_obj=3004 corrupt_obj=0 ok_mp=1 corrupt_mp=1 list_failed=3 list_parse_failed=0 check_failed=5 mp_check_failed=0 journal_snapshot_failed=0 total_sec=405.00
2026/12/19 10:41:09 bucket=ef scan ok list_all=88000 list_obj=87000 list_mp=1000 list_calls=95 get_calls=88000 ok_obj=87000 corrupt_obj=0 ok_mp=1000 corrupt_mp=0 list_failed=0 list_parse_failed=0 check_failed=0 mp_check_failed=0 journal_snapshot_failed=0 total_sec=63.00
2026/12/19 10:41:09 account=1 ak=<账户2的AK> sk=*** buckets=[gh]
2026/12/19 10:41:09 bucket=gh not_scanned err=operation error S3: HeadBucket, https response error StatusCode: 404
2026/12/19 10:41:09 buckets=4 ok=2 failed=1 not_scanned=1
```

补完的那次执行里，已经做完的桶记为跳过；同一次执行里既重列了又重查了的桶有两行：

```
2026/12/19 11:00:00 bucket=ab skipped
2026/12/19 11:00:00 bucket=cd start
2026/12/19 11:00:20 bucket=cd scan failed list_all=88 list_obj=86 list_mp=2 list_calls=4 get_calls=88 ok_obj=86 corrupt_obj=0 ok_mp=2 corrupt_mp=0 list_failed=0 list_parse_failed=0 check_failed=2 mp_check_failed=0 journal_snapshot_failed=0 total_sec=18.00
2026/12/19 11:00:22 bucket=cd recheck failed read=5 list_failed=0 get_calls=5 ok_obj=4 corrupt_obj=0 ok_mp=1 corrupt_mp=0 check_failed=1 mp_check_failed=0 parse_failed=0 total_sec=2.00
```

- 每个桶的结果有三种：`ok`、`failed`、`not_scanned`。补完时跳过的桶记为 `skipped`，不带数字。
- 每个桶那一行里的数字，就是这个桶这次执行时它自己的汇总里的数字，和它自己 `run.log` 里 `=== summary ===` 那一块相同，只是改写成 `名字=值` 放在一行里，`total_sec` 放在最后。做法和 delete_marker_list_tool 相同。
- 数字只属于这一次执行，不把几次执行的结果相加（用户 2026-12-19 定）。一个桶分几次执行才做完时，每次执行各有一行，各自的数字是那次执行处理的数量。
- `bucket=<桶名>` 后面的 `scan` 或 `recheck` 说明这一行的数字来自哪一种处理。`scan` 是列举和检查，数字同扫描的汇总。`recheck` 是重查，数字同重查的汇总。只列举不检查时，`scan` 那一行的数字同只列举模式的汇总。
- 汇总按账户分组，每个桶在汇总里的那些行和它处理完时写的相同。
- `skipped` 的桶算在汇总最后一行的 `ok` 里。
- 汇总按账户分组，和 delete_marker_list_tool 相同：先写一行账户，再写这个账户下面的每个桶。
- 每个桶自己的 `run.log` 和现在一样，有配置、进度行和这个桶的汇总。进度行只写到终端和桶自己的 `run.log`，不写进这次运行的 `run.log`。
- 错误信息里的换行换成空格，一条记录只占一行。
- 补完命令靠 `run.log` 里有 `=== accounts ===` 这一行来认「这是一次扫描运行的目录」。给成别的目录会报错，包括某个桶自己的目录。

**退出码**：要处理的桶都是 `ok` 或 `skipped` 时是 0，否则是 1，并给出补完的命令，例如 `2 of 4 buckets are not ok; to finish them run again with -resume-dir out_20261219_103000`。

## 10. 出错时怎么办

- **检查桶时存储给了应答，但是拒绝了**：这个桶记为 `not_scanned`，接着处理下一个桶。补完时会再检查一次。
- **检查桶时存储没有应答**：整次运行停下并报错，退出码 1。
- **处理一个桶时出错**（例如结果文件创建不了）：整次运行停下并报错，退出码 1。这个桶的目录里没有「做完」的标志，补完时会接着做或者从头做。
- **结果写不到磁盘**（例如磁盘满了）：写 `list_checkpoint.txt` 之前要先确认结果已经写到磁盘，结果写不进去时这份进度记录就写不出来，文件里记的仍然是没做完的目录。所以这个桶不会变成 `ok`，退出码是 1。具体原因在这个桶自己的 `run.log` 和汇总的 `journal_snapshot_failed` 里。
- **补完时给的目录不是一次扫描运行的目录**：报错退出，什么都不处理。

## 11. 和现在不一样的行为

- **扫描的结果文件多了一层目录。** 从 `out_20261219_103000/list_failed.txt` 变成 `out_20261219_103000/ab/list_failed.txt`。
- **配置里的 `ak`、`sk` 换成了 `accounts`。** 旧配置启动时报错。
- **`-bkt` 从必填变成可选。**
- **有桶没做完时退出码是 1。** 以前列举失败、检查失败时退出码仍然是 0，只能去看失败文件。
- **原有的六个参数必须和 `-bkt` 一起用。**
- **不带 `-resume-dir` 重新运行时，每个桶都从头扫描。** 使用时间戳目录时每次都是新目录，删不到旧东西。原来把 `output_dir_timestamp` 设成 `false`、让几轮结果追加到同一个目录的做法，用 `-resume-dir` 补完时不再需要，因为它把结果写回原来的目录。只处理一个桶的 `-resume-list`、`-resume-check`、`-resume-backup` 仍然要在同一个目录里续跑，它们照旧需要 `output_dir_timestamp: false`。

## 12. 我拍板的决定（可以否决）

1. **不新增状态文件，用每个桶目录里已有的文件判断是否做完**（用户 2026-12-19 同意）。
2. **补完命令一条命令只做一轮，不自己循环**（用户 2026-12-19 确认）。
3. **补完时三类都管：被杀的接着做，列举失败的重列，检查失败的重查**（用户 2026-12-19 确认）。
4. **重查的对象固定为这次执行开始前就检查失败的那些。** 这一轮里新出现的失败留给下一次执行。
5. **存储拒绝访问某个桶时继续下一个桶，存储没有应答时整次运行停下。** 和 delete_marker_list_tool 相同。
6. **保留 `-list-file` 和 `-resume-list`。** 行为不变，但必须和 `-bkt` 一起用。
7. **桶名不能是 `.`、`..`，也不能含有 `/`、`\`。**
8. **`list_checkpoint.txt` 读不出来时从头扫描。**
9. **扫描运行开始处理一个桶时，先删除这个桶目录里上一次的结果，再检查桶能不能访问。**
10. **`-resume-dir` 在参数顺序里排在 `-resume-list` 之后**，其余顺序不变。
11. **运行目录里新增 `prefix.txt`，记这次运行用的前缀。** 补完时需要从头扫描的桶按它扫描。不加这个文件的话，用 `-prefix` 扫描多个桶的运行被杀之后，还没轮到的桶在补完时只能扫整个桶，或者不知道该扫哪里。
12. **这次运行的 `run.log` 里，每个桶的行带这个桶自己的汇总数字**（用户 2026-12-19 定：做法和 delete_marker_list_tool 相同，汇总按账户分组，只记这一次执行的数字，不把几次执行相加，也不新增记数字的文件）。

## 13. 留给实现者

- 代码放在哪个文件、函数怎么拆分。建议新开一个文件放逐个桶处理和补完的代码。
- 怎么从扫描一个桶的代码里拿到数字。`run` 和 `runCheckFile` 现在只返回错误，统计数字留在它们内部。做法是把 `run` 里扫描的部分原样移到一个新函数里，例如 `scanBucket(cfg *Config, bucket, prefix, listFile, resumeList string, stdout io.Writer) (StatsSnapshot, error)`，它在最后多返回一份统计；`run` 的参数和返回值不变，改为调用这个新函数。`runCheckFile` 同样处理。这样现有的测试不用改，行为也不变。
- 逐个桶处理和补完的代码调用新函数，把返回的数字写进这次运行的 `run.log`。调用之前把 `cfg.OutputDir` 设成 `<运行目录>/<桶名>`，把 `cfg.AK`、`cfg.SK` 换成这个桶所属账户的。补完时「接着扫」就是把桶目录作为 `resumeList` 传给新函数，「重查」就是把桶目录作为续跑的目录传给重查的新函数。
- 判断 `list_checkpoint.txt` 能不能读出来，可以复用 `seedFromJournal`：对一个临时建的 `Lister` 调用它，看它是否报错。
- 每个桶的日志：`run` 的输出和 `log` 包的输出（快照记录、节点隔离等）在处理这个桶期间写到终端和这个桶自己的 `run.log`，处理完再切换回这次运行的 `run.log`。
- 运行记录里每一行的确切文字。
- 删除旧结果时具体删哪些文件，按 8.3 列的清单。
- 测试的名字和写法。可以照 `main_test.go` 用一个假的 S3 服务，照 `journal_kill_test.go` 用真的子进程和 `SIGKILL`。

设计里写明的行为都要有测试：

- 配置的三种检查。
- 按配置里的顺序扫描每个桶，每个桶用的是自己账户的密钥，结果在自己的子目录里，子目录里的文件和现在扫描一个桶时相同。
- 一个桶在检查时被存储拒绝，后面的桶照常扫描；存储没有应答时整次运行停下。
- 退出码。
- 参数不能一起使用的情况：`-resume-dir` 和 `-prefix`；六个原有参数没有和 `-bkt` 一起用；`-resume-dir` 给的目录不是一次扫描运行的目录。
- 补完时每个桶的处理：
  - 已经做完的桶跳过。
  - 做到一半被杀的桶从 `list_checkpoint.txt` 接着扫，不从头来。
  - `list_checkpoint.txt` 读不出来时从头扫描，旧的结果被删掉。
  - 有列举失败的桶只重列失败的页；上一轮的 `list_failed.txt` 不会被重复重试。
  - 检查失败的对象只重查一次；这一轮列举时新出现的检查失败不在这一轮重查。
  - 做到一半的重查从 checkpoint 接着做，这次执行不再开始新的重查。
  - 在「刚删掉 `list_failed.txt`」和「刚写好 `check_list.txt`」两个时刻被杀，下一次执行不丢任何对象。
  - 同一个桶连续补完两次以上：第二次补完留下的 `check_checkpoint.txt` 既不会让第三次报错，也不会让前面的对象被跳过。
- 用了 `-prefix` 的运行被杀之后补完：还没开始扫描的桶和需要从头扫描的桶，按 `prefix.txt` 里的前缀扫描。
- 运行记录里每个桶的行：数字和这个桶自己的汇总相同；同一次执行里既重列又重查的桶有两行；跳过的桶只有 `skipped`，不带数字。
- 运行记录里的每一行，以及按账户分组的汇总。
- 真实进程：扫描运行被杀两次、补完两次，每个桶最后都是 `ok`；所有桶的结果合起来等于桶里全部的对象。
- 现有测试要改的范围：
  - 用真实进程的四个测试（`journal_kill_test.go`、`check_file_kill_test.go`、`backup_resume_kill_test.go`、`command_line_test.go`）：它们写的配置文件要改成 `accounts` 的写法。其中 `journal_kill_test.go` 还要按新的目录结构改，并且用 `-resume-dir` 代替 `-resume-list`；另外三个的目录结构不变。
  - 直接调用 `run` 等函数、配置是用 `LoadConfig` 从写着最外层 `ak`、`sk` 的文件读出来的测试，要把配置改成 `accounts` 的写法：`TestRunCheckFileDispatch`、`TestJournalNotCreatedForFileInput`、`TestRunBackupFileEndToEnd`、`TestRunEndToEnd_smoke`。
  - 其余直接调用 `run` 的测试是自己构造配置的，不需要改。

这次没有新增发往存储的请求种类，仍然只有检查桶、列举和读取对象。

### 审查后的调整（2026-12-19，用户要求处理）

- **`prefix.txt` 是新的运行最先写出的文件**，比 `run.log` 还早。进程在这两步之间被杀，目录里有 `prefix.txt` 而没有 `run.log`，不算一次运行的目录，`-resume-dir` 会拒绝它，不会把一次运行按空前缀补完。
- **补完时目录里必须有能读出来的 `prefix.txt`。** 没有这个文件、读不出来、或者内容不是工具写出的形式，都报错退出，不处理任何桶。
- **名为 `run.log` 或 `prefix.txt` 的桶不能在扫描运行里处理。** 它的结果目录会和运行目录里的文件同名。工具在写任何文件之前拒绝并说明原因；这样的桶可以用带 `-bkt` 的六个参数处理。
- **`run.log` 在账户各行之后有一行 `run=new dir=<目录> prefix=<前缀>` 或 `run=resume dir=<目录> prefix=<前缀>`**，说明这次执行是新的运行还是补完。
- **「重查是否在进行」在一个桶的一次执行里只判断一次**，不重复读重查的清单。
- 进度文件读不出来而从头扫描时，桶自己的 `run.log` 里记一行原因；运行中途停下时，`run.log` 里记一行 `bucket=<桶名> stopped err=<原因>`。

## 14. 没有验证的地方

- 私有存储没有参与。所有验证只能在假 S3 和本地 minio 上做。
- 「从 `list_checkpoint.txt` 接着扫，会重新列到上一轮 `list_failed.txt` 里的每一个目录」，依据是现有扫描进度记录的设计（`AGENTS.md` 不变量 20），这次没有另外实测。

## 15. 工作量和要改的文档

工具代码估计新增 400 到 500 行（配置、逐个桶处理、补完、参数检查）。扫描一个桶的现有代码只做一处调整：`run` 和 `runCheckFile` 的内容移到两个新函数里，行为不变（见 13）。测试估计 600 行以上。这是读过代码后的估计，没有实际写过。

要改的文档是 `chunked_check_tool` 下的 `README.md`、`AGENTS.md`、`config.yaml` 和 `requirement.md`。
