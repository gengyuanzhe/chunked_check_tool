# chunked_check_tool 多账户逐桶备份设计文档（2026-12-19）

这份文档接着《多账户逐桶扫描设计文档》（`2026-12-19-batch-accounts-design.md`）：扫描现在是一次运行按顺序处理配置里的所有桶，结果在 `<运行目录>/<桶名>/` 里。这份文档讲备份怎么做成一样的：输入是扫描运行的目录，一条命令备份所有桶，一条命令补完。

## 1. 要解决的事

现在备份一个桶要一条命令：`chunked_check_tool -c config.yaml -bkt 桶名 -backup-file 清单文件`。清单要自己从扫描结果里拼：

```bash
cat out_<时间戳>/*/*/corrupted_objects.txt out_<时间戳>/*/*/corrupted_mp.txt | sort -u > backup_in.txt
```

备份桶在配置里只有一个（`backup_bucket`），所有桶的对象都写进它。备份被杀之后要自己判断该用 `-resume-backup` 还是 `-backup-file`，再对每个桶各执行一次。20 个桶就是 20 条命令，再加上每个桶各自的重试。

这次改成三件事：

- 把扫描运行的目录交给工具。工具一开始先把每个桶下面的损坏对象清单合并出来，全部合并完之后按配置里的顺序逐个桶备份。
- `-resume-dir <备份运行目录>` 一条命令补完所有没做完的桶：被杀的接着做，失败的重试。
- 每个源桶配自己的备份桶。

目标仍然是尽量少改现有的代码：备份一个桶的过程不变，新写的只有外面「逐个桶处理」「读扫描目录」「补完时怎么判断」的部分。

下面的例子沿用扫描设计文档的账户：账户 1 有 ab、cd、ef 三个桶，账户 2 有 gh 一个桶。扫描运行的目录是 `out_20261219_103000`，其中 ab 有 106 行损坏对象（分在三个 owner 目录里），cd 没有损坏对象，ef 有 12 行，gh 有 7 行而且它的扫描还没做完。

## 2. 这次不做的事

- **不改备份一个桶的过程。** HEAD、比 ETag、中转、比对 ETag，清单、行号记录（`backup_checkpoint.txt`）、结果文件，都不改。
- **不等扫描做完。** 备份开始时扫描目录里有多少行损坏对象就备份多少行（用户 2026-12-19 定，见第 3 节）。
- **不去重。**
- **不在清单或结果里记对象的 owner。** 以后要恢复时，owner 从扫描目录里查（用户 2026-12-19 定，见第 13 节）。
- **不做恢复**（把对象从备份桶写回源桶）。
- **不把扫描和备份连成一次运行。** 扫描有自己的补完命令，备份也有自己的。
- **不做多个桶一起重查**（不带 `-bkt` 的 `-check-file`）。
- **`-backup-file` 和 `-resume-backup` 的行为不变**，仍然必须和 `-bkt` 一起用。它们唯一的变化是备份桶改从 `backup_buckets` 里按 `-bkt` 的桶查。
- **不自动查询账户下有哪些桶。**
- **启动检查不多查备份桶**，仍然只检查源桶能不能访问。备份桶写不进去时，清单归档（它是往备份桶写的第一个请求）就会失败，这个桶记 `not_backed_up` 并写明原因，见第 7 节。
- **不做旧配置的兼容。** `backup_bucket` 这个键不再读。

## 3. 考虑过的做法

**结果目录怎么放。**

- 所有桶共用一个目录和一份清单。`-resume-backup` 和 `-backup-file` 的用法不变，但每一行要记住自己的桶，每个 worker 要给每个源桶各建一个客户端，清单归档没有自然的去处；`mismatch.txt` 里混着几个桶的行，喂不进一次只认一个桶的 `-check-file`。改的是备份流程本身。
- 一个桶一个目录，和扫描运行相同。备份一个桶的代码不改；每个桶的目录就是现在的单桶结果目录，现有的单桶命令都能接着用。选这个。

**扫描还没做完的桶。**

- 不备份，等扫描做完，补完命令每次再看一遍扫描目录。每个桶要备份的行一次定下来。代价是一个桶里只要有几行永远查不过（例如对象已经被删），它的损坏对象就一直不备份。
- 有多少行备份多少行。扫描后来又查出的损坏对象，等扫描做完后对这个桶再备份一次，整个桶再传一遍。用户选了这个。

**清单从哪里来。**

- 使用者给一个文件（现在的做法）。要手工拼，桶多的时候还要按桶拆开。
- 直接读扫描运行的目录。行本来就按桶分好了。选这个。

**清单什么时候合并。**

- 轮到一个桶才合并它的清单。越晚轮到的桶读到的行越全。代价是备份运行被杀时，排在后面的桶还没有清单，补完要去读扫描目录，扫描目录得一直留到每个桶都轮到。
- 新的运行一开始先把每个桶的清单都合并好，全部合并完才开始备份第一个桶。合并之后这次备份运行再也不读扫描目录，补完只看备份目录。代价有两个：所有桶的清单都是备份开始那一刻的，扫描还没做完的桶以后要再备份的会多一些；合并做到一半被杀时没有任何对象被备份，直接重新开始。用户选了这个（2026-12-19 提出）。

**owner。**

- 备份时把 owner 记下来。对象行的格式是固定的（第三个字段是 ETag，后面是 offsets），加不了字段；要记只能另外加文件。
- 不记。扫描目录里 owner 是目录名，恢复时去那里查。选这个。

## 4. 配置

```yaml
accounts:                  # 和扫描运行相同
  - ak: <账户1的AK>
    sk: <账户1的SK>
    buckets: [ab, cd, ef]
  - ak: <账户2的AK>
    sk: <账户2的SK>
    buckets: [gh]

backup_output_dir: ./backup_out

backup_buckets:            # 源桶名: 备份桶名
  ab: ab_backup
  cd: cd_backup
  ef: ef_backup
  gh: gh_backup
```

`backup_buckets` 换掉原来的 `backup_bucket`。键是源桶名，值是备份桶的名字。对象写进备份桶时用原来的对象名（现在的做法），所以每个源桶要有自己的备份桶。

这些检查只在备份的时候做，启动扫描运行时不做：

- `backup_output_dir` 没配：报错（不变）。
- 任何备份开始时、写任何文件之前，检查整份 `backup_buckets`。单桶的 `-backup-file`、`-resume-backup` 和备份运行都做这两个检查：
  - 两个源桶不能映射到同一个备份桶。对象按原名写入，同名的对象会互相覆盖，而且两次都记成成功。
  - 备份桶不能是 `accounts` 里的桶。否则备份会把那个源桶里同名的对象盖掉。
- 备份运行里一个桶的清单有行时，`backup_buckets` 里必须有它。没有的话这个桶记 `not_backed_up` 并写明原因，接着处理下一个桶（见第 7 节）。清单是空的桶不需要备份桶。单桶的 `-backup-file`、`-resume-backup` 遇到这种情况在启动时报错（不变）。
- `backup_buckets` 里有、而 `accounts` 里没有的源桶，不管。值为空的条目算作没有备份桶。
- 前两个整份映射的检查是在备份运行里做的，出错时备份运行报错退出，退出码是 1（和扫描运行的配置检查相同）。单桶的 `-backup-file`、`-resume-backup` 遇到这些问题仍然是启动时的用法错误，退出码 2。

旧配置里写的是 `backup_bucket`：这个键现在被忽略。单桶的备份参数在启动时报「这个桶没有备份桶」；备份运行里清单有行的桶记成 `not_backed_up`。

**密钥。** 读源桶和写备份桶用的是同一把密钥，就是源桶在 `accounts` 里所属账户的密钥（现在的做法）。所以每个备份桶要建在它的源桶账户能写的位置。

**涉及的两条 S3 规则**（AWS 文档，User Guide）：

- 《General purpose bucket naming rules》（`bucketnamingrules`）：桶名是全局唯一的，同一个分区里一个桶名在桶删除之前不能被另一个账户使用。
- 《Access control in Amazon S3》（`access-management`，「Bucket or resource owners」一节）：建桶的账户拥有它，别的账户要往里写得由桶的拥有者授予。

aws-sdk-go-v2（core v1.48.0、service/s3 v1.114.10）和 minio-go（v7.4.1）在这两点上一样：密钥属于客户端，桶名是每次调用的参数，SDK 里没有判断桶属于谁的代码（`aws/config.go:33`、`service/s3/api_op_PutObject.go:210`；minio-go 的 `api.go:60`、`api-put-object.go:332`）。私有存储上是不是这两条规则，没有验证（见第 16 节）。

## 5. 命令

```bash
# 开始一次备份运行，输入是扫描运行的目录
./chunked_check_tool -c config.yaml -backup-dir out_20261219_103000

# 只备份一个桶
./chunked_check_tool -c config.yaml -bkt cd -backup-dir out_20261219_103000

# 补完一次备份运行
./chunked_check_tool -c config.yaml -resume-dir backup_20261219_150000
```

| 参数 | 说明 |
|---|---|
| `-backup-dir <目录>` | 新增。一次扫描运行的输出目录，每个桶要备份的行从它自己的子目录里来。可以和 `-bkt` 一起用，只备份这一个桶。不能和其他指定文件或目录的参数一起用，也不能和 `-prefix` 一起用（前缀只对扫描有意义）。也不能就是 `backup_output_dir` 这个目录（写法不同但指向同一个目录的也算）：是的话报错退出，一个文件都不写，理由见第 6 节。 |
| `-resume-dir <目录>` | 现在也能补完备份运行，目录是备份运行的目录。补完只看这个目录，不读扫描目录。工具按目录里 `run.log` 的内容分辨这是哪一种运行的目录（见第 10 节）。其余不变。 |

用法里 `-backup-dir` 排在 `-backup-file` 后面，其余顺序不变。

## 6. 输出目录

每次备份运行一个目录，目录名是 `backup_output_dir` 加时间戳，和现在一样。每个桶有自己的子目录，里面的文件和现在 `-bkt 桶名 -backup-file` 的结果目录完全相同。

```
backup_20261219_150000/
├── run.log                   # 这次运行的记录
├── scan_dir.txt              # 这次备份读的扫描目录，新增；里面是它的绝对路径
├── ab/                       # 和现在「-bkt ab -backup-file」的结果目录相同
│   ├── run.log               # 备份 ab 时的配置、进度行和汇总
│   ├── backup_list.txt       # 106 行，从扫描目录里合并出来的
│   ├── backup_checkpoint.txt
│   ├── backup_ok.txt
│   ├── backup_failed.txt
│   ├── mismatch.txt
│   └── ...
├── cd/                       # backup_list.txt 是空文件
├── ef/
└── gh/
```

- 补完时结果写回原来的目录，不新建带时间戳的目录。
- `scan_dir.txt` 只在一次新的备份运行开始时写，比 `run.log` 早。它记这次备份的清单来自哪个扫描目录。补完不读扫描目录，所以补完不用它找文件；它用在两处：补完时 `run=resume dir=… scan_dir=…` 那一行里的 `scan_dir=` 是它的内容（见第 10 节）；合并没有全部做完就被杀时，`-resume-dir` 的报错里用它给出重新开始的命令（见第 9 节）。只有 `scan_dir.txt`、还没有 `run.log` 的目录不算一次运行的目录，`-resume-dir` 会拒绝它。
- **名为 `run.log`、`scan_dir.txt` 的桶不能在备份运行里处理**，理由和扫描运行里名为 `run.log`、`prefix.txt` 的桶相同：它的结果目录会和运行目录自己的文件同名。启动时拒绝并说明原因，一个文件都不写。这样的桶可以用带 `-bkt` 的 `-backup-file`、`-resume-backup` 处理。
- **`output_dir_timestamp: false` 时**目录是固定的，里面可能有上一次备份运行的结果。新的运行在合并清单之前，先把每个要处理的桶目录里旧的 `.txt` 和 `.txt.tmp` 删掉，`.log` 留着（和扫描运行的 `clearBucketResults` 相同），不让旧的清单被当成这一次的。默认的时间戳目录是新的，删不到东西。同一个理由要求 `-backup-dir` 给的目录不能就是 `backup_output_dir` 这个目录：是同一个目录的话，删掉的是扫描运行自己的结果文件（每个桶目录下的 `list_checkpoint.txt`、`check_failed.txt` 这些）。所以启动时先拒绝这样的运行（`sameDirectory`，`os.Stat` 加 `os.SameFile`，写法不同但指向同一个目录的也算），一个文件都不写。这种情况只在 `output_dir_timestamp: false` 时才会遇到。

## 7. 备份运行分两步

新的运行（`-backup-dir`）分两步，第二步在第一步全部做完之后才开始。补完（`-resume-dir`）只有第二步。

**第一步，合并清单。** 对配置里的每个桶（或者 `-bkt` 指定的那一个），按配置里的顺序，把它的损坏对象清单合并到它自己的目录里（怎么读见第 8 节）。每个桶一份 `backup_list.txt`；扫描目录里没有这个桶的目录时也写一份空清单。合并某个桶时出错（损坏文件读不出来）：整次运行停下并报错。这时还没有备份任何对象，用 `-backup-dir` 重新开始。

**第二步，逐个桶备份。** 对每个桶依次做，一个桶做完才开始下一个：

1. 在这次运行的 `run.log` 里记 `bucket=<桶名> start`。
2. 清单是空的：这个桶没有要备份的东西，记一行数字都是 0 的结果（`read=0`），不做别的。
3. 清单有行，而 `backup_buckets` 里没有这个桶：记 `bucket=<桶名> not_backed_up err=…`，接着处理下一个桶。清单留着：补上配置以后执行 `-resume-dir`，它被当作做到一半的备份，从第 1 行开始做。
4. 备份这个桶，过程和 `-bkt 桶名 -resume-backup <桶目录>` 完全相同：检查源桶能不能访问 → 把清单归档到这个桶的备份桶（`.backup_lists/backup_list_<时间戳>.txt`）→ 逐行处理（HEAD、比 ETag、中转、比对 ETag）→ 最后一次行号记录。读源桶用这个桶所属账户的密钥，写进它自己的备份桶。
5. 在 `run.log` 里记这个桶的结果行。

每个桶在自己的 `run.log` 和终端上，一次执行里只有一个配置快照和一个汇总，和扫描运行相同。备份是这个桶唯一的一步，两样都由它自己打印。

**合并全部做完之后，这次备份运行不再读扫描目录。** `run.log` 里出现第一行 `bucket=<桶名> start`，就说明每个桶的清单都已经合并好。从这一刻起，扫描目录对这次备份运行没有用了，被杀之后补完也不需要它（见第 9 节）。

第 4 步里任何一处出错，按错误里有没有 HTTP 状态码分开，和扫描运行相同：

- **存储应答了，但是拒绝了**（错误里有 HTTP 状态码），而且这次拒绝让这个桶的备份到此为止。有两种：检查源桶时被拒绝（403 密钥不对、404 桶不存在、5xx 等）；往备份桶写的时候被拒绝，实际上就是清单归档那一步，它是往备份桶写的第一个请求。这个桶这次什么都没备份，记 `bucket=<桶名> not_backed_up err=…`，接着处理下一个桶。清单归档之后中转某个对象时被拒绝的，只是这一行失败（进 `backup_failed.txt`），这个桶的结果是 `failed`，由 `-resume-dir` 重试。清单已经在它的目录里，解决之后执行 `-resume-dir`：还没开始备份过的桶从第 1 行做，做到一半停下的桶从行号接着做。
- **存储没有应答**（连接不上、超时，错误里没有状态码）：每个桶都会遇到同样的问题，整次运行停下并报错。
- 不带状态码的错误（例如处理了一些行之后清单读不出来）：整次运行停下并报错。已经得到的行号记录和结果都在，下一次执行接着做。

**为什么一份全新的清单也走「续跑」这条路。** 现有的备份代码只认两种来路：从输入文件复制清单（`-backup-file`），或者从上一轮的清单和行号记录接着做（`-resume-backup`）。清单已经在桶目录里、没有行号记录的时候，续跑那条路就是从第 1 行做起，它会把清单原样重写一遍再开始。扫描运行里的重查也是这样开始的（`recheckWithBucketLog`）。多出来的那一次读写是顺序的，和上传相比可以忽略。

## 8. 读扫描目录：一个桶的清单怎么来

读的是 `<扫描目录>/<桶名>/` 下每个子目录里的两个文件：

```
out_20261219_103000/ab/
├── owner_a/
│   ├── corrupted_objects.txt     60 行
│   └── corrupted_mp.txt           4 行
├── owner_b/
│   └── corrupted_objects.txt     40 行      ← 这个 owner 没有损坏的多段对象，就没有第二个文件
└── _unknown/
    └── corrupted_objects.txt      2 行      ← LIST 没有给出 owner 的对象

→ backup_20261219_150000/ab/backup_list.txt   106 行
```

规则：

- 桶目录下的子目录都算 owner 目录，按目录名排序。桶目录下的文件（`run.log`、`list_checkpoint.txt` 这些）不读。上面的图只是在列目录，不是清单里的顺序：`_unknown` 的下划线排在字母前面，所以清单里它的行在最前。
- 每个 owner 目录里先读 `corrupted_objects.txt`，再读 `corrupted_mp.txt`。哪个文件不存在就跳过：这两个文件是有了第一行才创建的，一个 owner 没有损坏的多段对象就没有第二个文件；`multipart_check_mode: 0` 时所有 owner 都只有第一个文件。
- 行原样抄过去，不解析，不去重，不排序。
- 某个文件的最后一行没有换行符，说明它是扫描被杀时写了一半的：这一行丢掉，在这个桶的 `run.log` 里记一行。扫描续跑的时候会重查这个对象，文件后面有它完整的行。
- 用 `putRunList` 写清单：先写临时文件、落盘，再改名。所以 `backup_list.txt` 要么完整，要么不存在。
- 读的时候出错（某个损坏文件打不开、读出错）：整次运行停下并报错。这时还没有备份任何对象，用 `-backup-dir` 重新开始。
- 读扫描目录时只读文件，不给存储发任何请求。

**读到扫描还没做完的桶。** 合并一个桶的清单之前判断这个桶的扫描做完没有，用的是扫描补完命令的那三个条件（`scanBucketDone`）。没做完就在这次运行的 `run.log` 里记一行，备份照做，退出码不变：

```
bucket=gh scan not finished: <原因>; the rows read are those the scan had written so far — back the bucket up again with -bkt gh -backup-dir /data/out_20261219_103000 once its scan is finished
```

原因是下面四种里遇到的第一个，每行只占一行：

- 扫描目录里没有这个桶的目录。
- 列举还没做完（扫描目录里这个桶的 `list_checkpoint.txt` 不是空文件，或者不存在）。
- 有检查失败的对象还没有重查（扫描目录里这个桶的 `check_failed.txt` 或 `mp_check_failed.txt` 不为空）。
- 有重查做到一半。

这一行在合并清单时写，所以都在第一行 `bucket=<桶名> start` 之前，每个这样的桶一行。这个桶自己的 `run.log` 里也记一行同样意思的。同一次执行的汇总里再带着它，汇总最后一行的 `scan_unfinished` 是这样的桶的个数。只有新的运行读扫描目录，所以只有开始的那次执行有这一行；以后补完时这个桶是 `skipped` 或者带数字的结果行，`scan_unfinished` 是 0。

这一行在提醒一件事：这个桶的损坏对象以后还会增加，扫描做完后要再备份一次（见第 13 节）。

## 9. 补完

```bash
./chunked_check_tool -c config.yaml -resume-dir backup_20261219_150000
```

重复执行这条命令，直到退出码为 0。**每次执行，每个桶最多往前做一轮**：被杀的接着做完不算重试；上一轮正常结束留下的失败重试一遍；这一轮里新出现的失败留给下一次执行。命令自己不循环，理由和扫描运行相同：有的失败重试多少次都还在。

**补完只看备份目录，不读扫描目录。** 每个桶的清单在新的运行一开始就全部合并好了，之后每个桶只看自己目录里的文件。

开始之前检查两件事，任何一件不满足就报错退出，不处理任何桶，也不动任何文件：

- 目录里 `run.log` 的内容说明这是一次备份运行。
- 这次执行要处理的每个桶（配置里的全部桶，或者 `-bkt` 指定的那一个）的目录里都有 `backup_list.txt`。有桶没有时，目录里的样子分不清是哪一种，报错里两种都写、各配一条命令：这次运行是在清单合并完之前停下的，还没有备份任何对象，整个运行用 `-backup-dir <扫描目录>` 重新开始（带 `-bkt` 开始的带上同一个 `-bkt`；重新开始只是把清单再合并一遍，不损失东西）；或者这个桶不在这次运行里（它当初是带 `-bkt` 开始的，或者这个桶是运行开始之后才加进 `accounts` 的），用 `-bkt <桶名> -backup-dir <扫描目录>` 单独备份它，其他桶一个桶执行一次 `-resume-dir <备份目录> -bkt <桶名>`。命令里的扫描目录取自 `scan_dir.txt`，读不出来时写 `<scan dir>` 并在报错里说明。单独备份在默认的时间戳目录下是另一次运行、有自己的目录，原目录不带 `-bkt` 就补不完，恢复时两个目录的 `backup_ok.txt` 都要用。清单在、但是看不了（例如没有权限）时，报的是那个错误，不带这两条命令：只有「不存在」才说明清单没有合并过。

对配置里的每个桶（或者 `-bkt` 指定的那一个），按顺序判断第一个符合的情况：

| 桶目录里的情况 | 怎么做 |
|---|---|
| `backup_checkpoint.txt` 的行号小于清单的行数（没有行号文件算 0） | 做到一半被杀。接着做：清单变成行号之后剩下的行，行号从剩下的行里重新数（和 `-resume-backup` 相同） |
| 行号等于清单的行数，`backup_failed.txt` 有行 | 重试一轮，见下 |
| 行号等于清单的行数，`backup_failed.txt` 没有行或者不存在 | 做完了，记 `bucket=<桶名> skipped` |

数不出清单的行数、`backup_checkpoint.txt` 的内容不是行号，或者它的行号比清单的行数大（它说的是另一份清单，接着做会漏掉清单里的行；单桶的 `-resume-backup` 对这种状态同样拒绝）：整次运行停下并报错（见第 11 节）。

**做之前先说明对这个桶做什么**，和扫描运行补完时的做法相同：接着做之前记一行 `bucket=<桶名> backup: go on from row <N>`，N 是它从清单的第几行开始（行号加 1，没有行号文件时是 1）；重试一轮之前记一行 `bucket=<桶名> backup: new round from backup_failed.txt`。跳过的桶没有这种行。这两行和结果行一样也打到终端上。

「接着做」和「重试一轮」之前也要确认 `backup_buckets` 里有这个桶，因为两次执行之间配置可能改过。没有的话和第 7 节的第 4 步一样记 `not_backed_up`，这个桶的文件不动。

**重试一轮**：把 `backup_failed.txt` 里的行写成新的 `backup_list.txt`，然后删掉 `backup_failed.txt`，再从第 1 行做。

- 写清单必须用 `putRunList`，它会先删掉旧的 `backup_checkpoint.txt`。留着它，新一轮的清单比它短时会报「checkpoint 超过了清单的行数」，而且每次都报；清单比它长时会跳过前面几行，而这些对象的失败记录已经删掉了，桶会被错判成做完。
- 先写新清单，再删 `backup_failed.txt`，顺序不能反。中间被杀时这些行同时在新清单和失败文件里，下一次执行按「做到一半」接着做，之后失败文件里的旧行会再重试一次：重复，不漏。反过来先删失败文件，中间被杀时这些行两边都没有了，桶会被错判成做完。
- 复制时最后一行没有换行符的丢掉，在这个桶的 `run.log` 里记一行。
- 这一轮里新出现的失败写进新的 `backup_failed.txt`，留给下一次执行。

**一个桶做完了没有**：清单的行都处理完（行号不小于清单的行数），并且 `backup_failed.txt` 没有行。`mismatch.txt`（对象在扫描之后被改写过的行）和 `parse_failed.txt` 不影响，数量在结果行里，和扫描运行对待 `mp.txt` 的方式相同。

**会重复做什么**：行号之后已经处理过的行再做一遍（最多一个 `backup_checkpoint_interval_sec` 间隔里处理的行），和 `-resume-backup` 相同；见 AGENTS.md 的不变量 29。

**例子。** 第一次执行 `-backup-dir out_20261219_103000`：四个桶的清单先全部合并好，然后开始备份。

- ab：106 行都处理完，其中 2 个对象被改写过（mismatch）。`ok`。
- cd：没有损坏对象。`ok`，`read=0`。
- ef：`backup_buckets` 里没有它。`not_backed_up`。
- gh：合并时扫描还没做完，读到 7 行；备份到第 5 行的时候进程被杀，行号记录停在 4。

第二次执行 `-resume-dir backup_20261219_150000`：

- ab、cd：跳过。
- ef：配置里补上了 ef 的备份桶。它的清单（12 行）已经在目录里，没有行号记录，从第 1 行做。其中 1 行上传失败。
- gh：从第 5 行接着做，第 5 到第 7 行。

第二次执行的退出码是 1，因为 ef 有 1 行失败。第三次执行：ab、cd、gh 跳过；ef 那一行失败变成新一轮清单，重试成功，`ok`。退出码 0。

**合并清单时被杀。** 有的桶有清单、有的没有，没有任何对象被备份。这时 `-resume-dir` 按上面的第二条报错，并给出重新开始的命令；用 `-backup-dir` 重新开始一次运行。默认的时间戳目录下，那个只合并了一部分清单的目录里没有任何要留的东西。

**扫描后来又查出的损坏对象怎么备份**：等这个桶的扫描做完后，对它再开始一次备份运行：

```bash
./chunked_check_tool -c config.yaml -bkt gh -backup-dir out_20261219_103000
```

这是一次新的运行，有自己的目录。它把 gh 所有的行再传一遍，已经传过的对象被相同的字节覆盖。不带 `-bkt` 就是所有桶再传一遍。本来就是等扫描全部做完才开始备份的话，用不到这一步。

## 10. 运行记录和退出码

这次运行的 `run.log` 在备份运行的目录里，每一行以时间开头，格式是 `2006/01/02 15:04:05`，后面写成 `名字=值`：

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

- 第一行是 `=== backup accounts ===`，扫描运行的第一行是 `=== accounts ===`。工具靠 `run.log` 里的这一行来认目录是哪一种运行的。按整行认：时间之后的内容正好是这一行。先找备份运行的那一行，再找扫描运行的那一行。两种都不是的目录，`-resume-dir` 报错退出、什么都不动。`-backup-dir` 要的是扫描运行的目录，给它一个备份运行的目录同样报错。
- 账户每个一行，然后一行 `run=new dir=<备份运行目录> scan_dir=<扫描目录的绝对路径>` 或者 `run=resume dir=… scan_dir=…`，说明这次执行是新的运行还是补完。
- 每个桶的结果有四种：`ok`、`failed`、`not_backed_up`、`skipped`。补完时跳过的桶记为 `skipped`，不带数字。
- 结果行 `bucket=<桶名> backup <ok|failed> <数字>` 里的数字是这个桶这次执行自己汇总里的：`read`、`backup_ok`、`backup_failed`、`backup_mismatch`、`parse_failed`，`total_sec` 放在最后，和它自己 `run.log` 里 `=== summary ===` 那一块相同。
- **数字只属于这一次执行，不把几次执行相加**（和扫描运行相同）。一个桶分几次执行才做完时，每次执行各有一行。
- `scan not finished` 那一行在合并清单时写，都在第一行 `bucket=<桶名> start` 之前。只有新的运行有，补完没有（见第 8 节）。
- 汇总按账户分组，和扫描运行相同：先写一行账户，再写这个账户下面的每个桶，每个桶的行和它处理完时写的相同。`skipped` 的桶算在末行的 `ok` 里。
- 末行 `buckets=N ok=A not_ok=B scan_unfinished=K`。
- 补完时，一个桶开始备份之前有一行 `bucket=<桶名> backup: go on from row N`，或者 `bucket=<桶名> backup: new round from backup_failed.txt`（见第 9 节）。
- 这次运行在某个桶上中途停下时，写一行 `bucket=<桶名> stopped err=<原因>`。
- 每个桶自己的 `run.log` 和现在一样，有配置、进度行和这个桶的汇总。进度行只写到终端和桶自己的 `run.log`，不写进这次运行的 `run.log`。
- 错误信息里的换行换成空格，一条记录只占一行。

**退出码**：要处理的桶都是 `ok` 或 `skipped` 时是 0，否则是 1，并给出补完的命令，例如 `1 of 4 buckets are not ok; to finish them run again with -resume-dir backup_20261219_150000`。读到扫描没做完的桶不影响退出码。

## 11. 出错时怎么办

- **检查源桶时存储给了应答，但是拒绝了**：这个桶记 `not_backed_up`，接着处理下一个桶。补完时会再检查一次。
- **检查源桶时存储没有应答**：整次运行停下并报错，退出码 1。
- **读扫描目录时出错**（某个损坏文件打不开、读不出）：整次运行停下并报错，退出码 1。这时还没有备份任何对象，用 `-backup-dir` 重新开始。
- **补完时有桶没有清单**（合并清单时被杀；当初是带 `-bkt` 开始的；或者这个桶是运行开始之后才加进 `accounts` 的）：报错退出，不处理任何桶，也不动任何文件。工具分不清是哪一种，错误里把两种情况和各条的命令都写出来：运行重新开始（`-backup-dir <扫描目录>`），或者单独备份这个桶（`-bkt <桶名> -backup-dir <扫描目录>`）、其他桶一个一个补完（`-resume-dir <备份目录> -bkt <桶名>`）。
- **处理一个桶时出错**（结果文件建不了、清单数不出行数、`backup_checkpoint.txt` 的内容不是行号、它的行号比清单的行数大、`backup_failed.txt` 不是不存在却看不了）：整次运行停下并报错，退出码 1。解决之后再次执行 `-resume-dir`，接着做这个桶。只有文件不存在才算没有失败的行，别的原因不把桶当成做完的。
- **结果写不到磁盘**（例如磁盘满了）：行号记录只在结果文件写到磁盘之后才写，所以这样的桶不会变成 `ok`，退出码是 1。原因在这个桶自己的 `run.log` 里。
- **`-backup-dir` 给的目录不是一次扫描运行的目录**（它的 `run.log` 里没有 `=== accounts ===`），或者就是 `backup_output_dir` 这个目录：报错退出，不创建备份运行的目录，不写任何文件。后一种只在 `output_dir_timestamp: false` 时才会遇到（理由见第 6 节）。
- **`-resume-dir` 给的目录不是任何一种运行的目录**：报错退出，目录里的文件不动。
- **`-resume-dir` 给的是扫描运行的目录**：补完扫描，和现在相同。

## 12. 和现在不一样的行为

- **配置里的 `backup_bucket` 换成了 `backup_buckets`。**
- **`-resume-dir` 也能补完备份运行。**
- **多了 `-backup-dir`。**
- **`-resume-dir` 指向备份运行的目录时可以不带 `-bkt`。**
- **备份运行的结果多了一层目录**：从 `backup_out_<时间戳>/backup_list.txt` 变成 `backup_out_<时间戳>/<桶名>/backup_list.txt`。只对备份运行而言；`-bkt 桶名 -backup-file` 的结果位置不变。

## 13. 使用时注意

- **补完之前确认上一次执行已经退出。** 两次执行同时进行会写同名的临时文件，清单和行号记录都可能写坏。
- **整机断电之后，如果 `backup_checkpoint.txt` 的内容不是行号**（例如成了空文件），或者它的行号比清单的行数还大（它说的是另一份清单），每次 `-resume-dir` 都会报错停下。删掉这个文件再补完，这个桶的清单从第 1 行重做，不会漏。
- **合并清单时被杀的运行不补完，重新开始。** `-resume-dir` 会报错并给出重新开始的命令（`-backup-dir <扫描目录>`）。这时还没有对象被备份，重新开始只是把清单再合并一遍，不损失什么。
- **扫描目录在清单合并完之前不能动，之后建议也留着。** 合并清单只需要开始后的几分钟，这期间被杀的话要靠扫描目录重新开始。合并完之后这次备份运行不再读它，怎么补完都不需要它。但以后还有两处要用，建议一直留着。一是恢复对象：每个对象原来的 owner 记在扫描目录里，它的那一行在 `<扫描目录>/<桶名>/` 下的哪个 owner 目录里，owner 就是谁；要恢复哪些对象，看备份目录里的 `backup_ok.txt`。二是对扫描后来又查出损坏对象的桶再备份一次。不要把同一个桶重新从头扫描到同一个目录（`output_dir_timestamp: false` 时不带 `-resume-dir` 再运行就是），那会删掉旧的扫描结果。
- **读到扫描没做完的桶以后要再备份一次。** `run.log` 里有 `scan not finished` 这样的行，或者汇总末行的 `scan_unfinished` 不是 0，就说明有这种桶。等它的扫描做完后用 `-bkt <桶名> -backup-dir <扫描目录>` 对它再备份一次。
- **扫描被杀后又续跑过的桶，损坏文件里可能有一行是两行粘在一起的。** 进程被杀时一行只写进去一部分，续跑的结果接在它后面。这一行备份时读不懂，进 `parse_failed.txt`。它开头的那个对象在续跑时重查过，文件后面有它完整的行，所以不影响备份，不用处理。
- **重复的行会备份两次。** 扫描被杀后续跑时重查过的对象，在损坏文件里会出现两次。`read` 和 `backup_ok` 各算两次，对象被相同的字节覆盖。
- **备份运行被 kill -9 时会在备份桶遗留未完成的分段上传**，和现在相同（AGENTS.md §7.6）。
- **两次执行之间改了配置**（例如换了某个桶的备份桶），已经做完的桶仍然跳过。
- **恢复出来的对象属于谁**不在本设计里。私有存储按上传者记对象的归属（推断，见第 16 节），用源桶账户的密钥写回去的对象属于这个账户，不是对象原来的 owner。

## 14. 我拍板的决定（可以否决）

用户定的：

1. **输入是扫描运行的目录；新的运行一开始先把每个桶的清单都合并好，全部合并完才开始备份**（用户 2026-12-19 提出，替掉此前确认的「轮到一个桶才合并」，为了让补完不依赖扫描目录）。
2. **不等扫描做完，有多少行备份多少行**（用户 2026-12-19 选）。
3. **一个桶一个目录**（用户 2026-12-19 确认整套做法）。
4. **备份里不记 owner，恢复时从扫描目录里查**（用户 2026-12-19 定）。
5. **每个源桶配自己的备份桶**（用户之前定的）。

我定的：

6. **读到扫描没做完的桶时记一行，汇总末行带个数，退出码不变。** 不记的话，备份正常结束以后没有任何地方提醒这些桶以后要再备份一次。
7. **运行目录里有 `scan_dir.txt`，记扫描目录的绝对路径。** 它只记输入在哪里，不用来判断桶做完没有。补完不靠它读扫描目录；它的内容写在每次执行 `run=… scan_dir=…` 那一行里，合并没有全部做完就被杀时，`-resume-dir` 的报错还用它给出重新开始的命令。
8. **新的运行在合并清单之前先删每个桶目录里旧的 `.txt`**（理由见第 6 节）。
9. **`backup_buckets` 的检查分两处。** 重复的备份桶、备份桶是 `accounts` 里的桶，在任何备份开始时报错；缺某个桶的映射，在备份运行里记 `not_backed_up`，别的桶照常。
10. **备份桶用源桶账户的密钥写**（不变）。如果备份桶属于另一个账户、要另一把密钥，要多一个写用的客户端，那要另外设计。
11. **一个桶做完的条件**：清单的行都处理完，并且 `backup_failed.txt` 没有行。`mismatch.txt` 和 `parse_failed.txt` 不挡 `ok`。
12. **重试一轮里先写新清单，再删失败文件**（理由见第 9 节）。
13. **不去重；最后一行没写完的丢掉。**
14. **用的词**：备份没做成的桶记 `not_backed_up`；`run.log` 的第一行是 `=== backup accounts ===`；`-backup-dir` 在用法里排在 `-backup-file` 后面。
15. **清单归档的名字沿用续跑的** `.backup_lists/backup_list_<时间戳>.txt`，每个桶归档到它自己的备份桶。
16. **一份全新的清单也走续跑那条路开始**（理由见第 7 节）。
17. **`-backup-dir` 不能和 `-prefix` 一起用。** 前缀只对扫描有意义，一起给的话会被悄悄忽略。
18. **合并没有全部做完就被杀的运行不补完，而是重新开始。** 这时没有任何对象被备份，重新开始只是把清单再合并一遍；这样补完永远不需要扫描目录。
19. **补完时先说明对一个桶是接着做还是重试一轮**（`bucket=X backup: go on from row N`、`bucket=X backup: new round from backup_failed.txt`）。写法仿照扫描运行补完时的 `bucket=X listing: …` 和 `bucket=X checking: …`，两种运行看着一致。
20. **`-backup-dir` 给的目录不能就是 `backup_output_dir`**（写法不同但指向同一个目录的也算）：启动时拒绝，一个文件都不写。理由见第 6 节：新的运行会删掉每个桶目录里旧的 `.txt`，是同一个目录时删掉的是扫描运行自己的结果。

## 15. 留给实现者

- 代码放在哪个文件、函数怎么拆分。建议新开一个文件放备份运行的外层，照 `batch.go` 的样子。
- 把 `runBackup` 的内容原样移到一个新函数里，例如 `backupBucket(cfg *Config, bucket, backupFile, resumeBackup string, stdout io.Writer) (StatsSnapshot, error)`，它多返回一份统计；`runBackup` 的参数和返回值不变，改为调用它（和 `runCheckFile`、`checkFileBucket` 相同）。现有的备份测试不用改。
- `backup_buckets` 怎么接进现有的代码。建议 `Config` 加一个 `BackupBuckets map[string]string`（`yaml:"backup_buckets"`），`BackupBucket` 改成不从文件读（`yaml:"-"`），由 `forBucket` 按桶填入，和 `AK`、`SK` 一样。这样 `BackupChecker`、`uploadBackupList`、`printConfig` 和直接构造 `Config{BackupBucket: …}` 的测试都不用改。`main` 里对单桶备份参数的检查，改成「`-bkt` 的桶在 `backup_buckets` 里有没有备份桶」。
- `snapshotValues` 加上备份模式（`ModeBackup`）的分支，数字同第 10 节；`TestSnapshotValuesMatchTheSummary` 加上这个模式。
- 读扫描目录的函数：列出桶目录的子目录、按名字排序、依次读两个文件。丢掉写了一半的最后一行可以复用 `copyWholeRows`，但它现在把这个记录写成「left out of the recheck」，在备份里要说成留给重试。
- 判断扫描做完没有、没做完的原因：`scanBucketDone` 只回答是不是，需要一种能说出哪一条没满足的写法。
- 分辨两种运行的目录、`main` 里的分发、参数互斥的检查。
- 结果的结构。`bucketResult` 是为扫描写的（有 `Scan`、`Recheck` 两个字段）。备份用自己的结构还是共用，按账户分组的汇总代码怎么共用，由实现者定。
- 每个桶的日志：照 `scanWithBucketLog` 写一个备份用的，桶的输出和 `log` 包的输出在处理这个桶期间写到终端和桶自己的 `run.log`，处理完再切换回来。
- 配置快照（`printConfig`）里现在没有输入目录这一项。运行目录的 `run.log` 里已经有 `scan_dir=`，要不要在桶的 `run.log` 里也写，由实现者定。
- 运行记录里每一行的确切文字（第 10 节里的是示例），尤其是 `scan not finished` 一行里四种原因的文字。
- 清单是空的桶要不要在它的目录里建 `run.log`，由实现者定。
- 测试的名字和写法。可以照 `batch_test.go` 用一个同时服务多个桶的假 S3，照 `batch_kill_test.go`、`backup_resume_kill_test.go` 用真的子进程和 `SIGKILL`。

设计里写明的行为都要有测试：

- 配置：`backup_buckets` 读得出来；`forBucket` 给 `BackupBucket` 填上这个桶的备份桶；`-backup-file`、`-resume-backup` 用 `-bkt` 那个桶的备份桶；两个源桶映射到同一个备份桶、备份桶是 `accounts` 里的桶，启动报错；清单有行而没有映射的桶记 `not_backed_up`，别的桶照常备份；清单是空的桶不需要映射。
- 新的运行：每个桶的清单是它各个 owner 目录里两个文件按顺序接起来的，缺一个文件也可以，不排序、不去重；清单写完整才改名；每个桶的清单都合并好之后才开始备份第一个桶；合并某个桶的清单出错时停下，一个对象都不备份；`scan_dir.txt` 里是绝对路径，比 `run.log` 先写出来；每个桶用它自己账户的密钥，写进它自己的备份桶；桶目录里的文件和单桶备份相同；清单归档在每个桶自己的备份桶里；`-bkt` 只处理一个桶；`output_dir_timestamp: false` 时旧的 `.txt` 被删掉、`.log` 留着。
- 读到扫描没做完的桶：四种原因各记一行，都在第一行 `bucket=<桶名> start` 之前，这个桶自己的 `run.log` 里也有一行；备份照做；`scan_unfinished` 的个数对；扫描做完的桶没有这一行；补完的执行里没有这一行。
- 补完：做完的桶跳过，没有说明行；做到一半的从行号接着做，做之前有一行 `go on from row N`；重试一轮之前有一行 `new round`；补完不读扫描目录（测试里不造扫描目录）；失败的行只重试一次，这一轮新出现的失败留给下一次执行；行号比清单的行数大时停下报错，这个桶不跳过；重试一轮写新清单时旧的行号记录被删掉；失败文件的最后一行没写完的丢掉；有桶没有清单时报错、不动任何文件、给出重新开始的命令；连续补完两次以上；`-bkt` 只补一个桶。
- 被杀的几个时刻，单测里把目录摆成那个样子就行：清单全部合并好、还没开始备份；合并做到一半（有的桶没有清单）；新清单写好、失败文件还没删。
- 出错：存储拒绝源桶时记 `not_backed_up` 并继续；存储没有应答时停下并记 `stopped err=`；扫描目录里一个文件读不出来时停下，一个对象都不备份；补完时有桶没有清单时报错、什么都不动；`-resume-dir` 给的目录不是运行目录；`-resume-dir` 给扫描运行的目录时仍然补完扫描；`-backup-dir` 给的不是扫描运行的目录；名为 `run.log`、`scan_dir.txt` 的桶被拒绝。
- 命令行：`-backup-dir` 被接受，可以不带 `-bkt`；它和其他指定文件或目录的参数、`-prefix` 互斥；用法里的顺序。
- 运行记录里的每一行，按账户分组的汇总，末行的三个数。
- 真实进程：两个桶各若干行。第一次执行在第一个桶备份途中被杀；补完时第一个桶从行号接着做完，第二个桶开始后被杀；再执行一次，第一个桶 `skipped`，第二个桶做完，退出码 0。核对备份桶里每个对象都在、字节和源对象相同；目录里的清单是完整的，没有留下 `.tmp` 文件。
- 现有测试要改的范围：
  - 配置文件里写着 `backup_bucket:` 的测试改成 `backup_buckets`：`config_test.go`（3 处）、`main_backup_test.go`（1 处）、`backup_resume_kill_test.go`（1 处）。
  - `TestCommandLineUsageListsTheModesInOrder` 加上 `-backup-dir`。
  - `TestSnapshotValuesMatchTheSummary` 加上备份模式。
  - 直接构造 `Config{BackupBucket: …}` 的测试不用改。

这次没有新增发往存储的请求种类，仍然只有检查桶、读取对象、上传对象（一次 PUT 和分段上传）和清单归档。

## 16. 没有验证的地方

- 私有存储没有参与。所有验证只能在假 S3 和本地 minio 上做。
- 私有存储上一个账户的密钥能不能写另一个账户的桶，没有验证。本设计里备份桶由源桶账户的密钥写，备份桶要建在这个账户能写的位置。
- 备份桶的名字要不要全局唯一，没有在私有存储上验证（AWS 文档说是）。工具的检查只看配置里映射的值。
- 「私有存储按上传者记对象的归属」是从「一个桶里有多个 owner ID」推出来的，没有验证。
- 一个桶的 owner 目录很多、损坏文件很大的时候，合并清单要多久没有量过（顺序读一遍、顺序写一遍）。

## 17. 工作量和要改的文档

工具代码估计新增 300 到 400 行（备份运行的外层：逐个桶、读扫描目录、补完），改动约 100 行（配置和检查、`runBackup` 的拆分、`main` 的分发和参数检查、`snapshotValues`）。备份一个桶的现有代码只做一处调整：`runBackup` 的内容移到多返回一份统计的新函数里，行为不变。测试估计 600 行以上。这是读过代码后的估计，没有实际写过。

要改的文档是 `chunked_check_tool` 下的 `README.md`、`AGENTS.md`、`config.yaml` 和 `requirement.md`。
