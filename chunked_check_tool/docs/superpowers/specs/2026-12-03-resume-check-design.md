# check-file 模式的断点续跑：`-resume-check` — 设计

日期: 2026-12-03
状态: 已批准（用户 2026-12-04：「开始处理」）。标了「实现者的决定」的地方是写设计时补上的，用户没有逐条确认过，可以改。

## 1. 背景

`-check-file` 模式现在没有断点记录，也不记录输入读到哪一行。进程被杀之后，要拿原输入减去已经有定论的对象，算出一份重跑输入（README「kill -9 后的续跑（`-check-file`）」）。这一步要读全部结果文件、排序、关联，文件大的话要花时间，也容易手工出错。

用户 2026-12-03 定了新的做法：check-file 复用 resume-backup 的模式，新增一种 `-resume-check` 模式。备份模式的 checkpoint 是同一天早些时候做的（`2026-12-03-backup-checkpoint-resume-design.md`），这份设计里没有特别说明的地方，做法都和它相同。

**名字。** 同一天工具的参数刚整理成两组：`-list-file`、`-check-file`、`-backup-file` 各拿一个失败文件做重试；`-resume-list` 从被杀的扫描轮接着扫。现在加上 `-resume-check`，续跑的参数也有了三个。用户选了「三个阶段各用各的名字」：

| 阶段 | 重试 | 续跑 | 结果目录里的清单 | checkpoint | 写 checkpoint 的间隔 |
|---|---|---|---|---|---|
| 列举（扫描） | `-list-file` | `-resume-list` | 没有（范围就是整个桶或一个前缀） | `list_checkpoint.txt` | `list_checkpoint_interval_sec`，默认 3600 |
| 检查（`-check-file`） | `-check-file` | `-resume-check` | `check_list.txt` | `check_checkpoint.txt` | `check_checkpoint_interval_sec`，默认 60 |
| 备份 | `-backup-file` | `-resume-backup` | `backup_list.txt` | `backup_checkpoint.txt` | `backup_checkpoint_interval_sec`，默认 60 |

三个续跑参数都直接指定上一轮运行的结果目录，不指定文件（用户 2026-12-03：`-resume-list` 也直接指定目录）。工具自己到目录里找本阶段的 checkpoint。`-resume-list` 以前指定的是快照文件本身，这次一起改，见第 8 节。

所以这项改动有两部分：

- **A. 扫描的两个名字再改一次，`-resume-list` 改成指定目录。** 下午刚定的 `check_checkpoint.txt` 和 `check_checkpoint_interval_sec` 本来就是给扫描用的，现在让给 check-file 模式，扫描改用带 `list` 的名字。扫描快照的内容和格式不变。
- **B. check-file 模式的 checkpoint 和 `-resume-check`。**

**配置里要注意的一点。** `check_checkpoint_interval_sec` 这个键的含义变了：以前是扫描快照的间隔，以后是 check-file 写 checkpoint 的间隔。已有配置里为扫描写的 `check_checkpoint_interval_sec: 600`，要改写成 `list_checkpoint_interval_sec: 600`，否则扫描用回默认的 3600 秒，而 check-file 每 600 秒才写一次 checkpoint。

## 2. 目标与非目标

目标：

- 被杀之后，用 `-resume-check <上一轮的结果目录>` 就能接着查，不需要脚本，也不需要人工比对文件。
- 被杀之后不会漏掉任何一行：没有处理完的行，续跑时一定会被处理。
- 每一轮的结果目录里都有这一轮的清单和这一轮的 checkpoint，所以可以连续续跑多次。

非目标：

- 不改 check-file 的检查逻辑：HEAD 之后先比 ETag、逐段探测、结果写进哪个文件，都和现在一样。
- 不改失败对象的补跑方式。checkpoint 之前就失败的行，照旧用 `-check-file <目录>/check_failed.txt` 这类文件重试。
- 不做信号处理，进程被杀时不执行任何收尾代码。
- 不改任何结果文件的行格式。
- 不改扫描快照的内容和格式。扫描这边只改两个名字，以及 `-resume-list` 从指定文件改成指定目录。
- 不改备份模式的行为。它的代码会被整理成两种模式共用，备份的做法本身不变。

## 3. 方案比较

| 方案 | 做法 | 代价 |
|---|---|---|
| **1. 行号 checkpoint（选定）** | 和备份一样：结果目录里留一份本轮的清单，运行中记「处理到第几行」 | 每轮多一份清单的副本；每 60 秒把结果文件刷一次盘 |
| 2. 继续求差集 | 把现在的手工步骤做成脚本 | 每次续跑都要读全部结果文件并排序，耗时和占用的临时空间随清单增长；备份模式当初就是为了去掉它才做的 checkpoint |
| 3. 复用扫描的快照 | 让 check-file 也写 `list_checkpoint.txt` | 快照记的是「哪些目录没做完」，check-file 没有目录，只有一行行的对象；按对象记就是每个对象一行，清单有多大快照就有多大 |

用户指定复用 resume-backup 的模式，所以是方案 1。

## 4. 做法

下面的「行」指清单里的一行，「行号」从 1 开始。「处理完」指这一行的结果已经交给输出：进了 `ok_objects.txt`、`ok_mp.txt`、`corrupted_objects.txt`、`corrupted_mp.txt`、`mp.txt`、`check_failed.txt`、`mp_check_failed.txt`、`parse_failed.txt` 中的某一个。

### 4.1 第一次运行（`-check-file <清单>`）

1. 和现在一样，预检，然后打开本轮结果目录（`output_dir`）里的各个结果文件。
2. 把清单复制成本轮结果目录下的 `check_list.txt`。先写成 `check_list.txt.tmp`，写到磁盘后改名。
3. 从 `check_list.txt` 读清单，开始检查。现在是从输入文件读，内容相同。
4. 运行中每隔 `check_checkpoint_interval_sec` 秒写一次 checkpoint（见 4.3）。
5. 全部做完后再写最后一个 checkpoint。

### 4.2 checkpoint 记什么

checkpoint 是结果目录下的 `check_checkpoint.txt`，内容是一个行号 N，表示本轮清单的第 1 行到第 N 行都已处理完。

N 不是「已经读到的最后一行」。多个 worker 并行处理，完成的顺序和清单的顺序不一致：读到第 30000 行时，第 28000 行可能还在等服务端应答。所以 N 是「最早一个还没处理完的行」的前一行。第 28000 行处理完后，N 才能往前走。

### 4.3 运行中怎么写

每个间隔做三件事，顺序固定：

1. 算出 N（见 4.2）。
2. 把所有结果文件写到磁盘上（刷出内存里的缓冲，并 fsync）。
3. 把 N 写进 `check_checkpoint.txt`。先写 `check_checkpoint.txt.tmp`，再改名。

每写成功一次，run.log 里记一行，和备份的一样：

```
2026/12/03 22:10:01 check: checkpoint /data/out_20261203_220000/check_checkpoint.txt: row 1234
```

写不出来的那次记一行 `check: checkpoint not written: …`，上一个 checkpoint 保留，检查照常进行。

全部做完后的最后一个 checkpoint 也是这三步，在结果文件关闭之前做。

### 4.4 续跑（`-resume-check <上一轮的结果目录>`）

1. 检查上一轮目录里有 `check_list.txt`。没有就报错退出。
2. 读上一轮目录里的 `check_checkpoint.txt`，得到 N。没有这个文件时 N 是 0。
3. 打开本轮结果目录里的各个结果文件。默认每轮用新的带时间戳的目录。
4. 把上一轮清单的第 N+1 行起到末尾，写成本轮的 `check_list.txt`。在 run.log 里记一行，例如：
   `check: resume from /data/out_20261203_210000: 60000 rows in its list, checkpoint after row 30000, 30000 rows to check`
5. 从本轮的 `check_list.txt` 读清单，开始检查，运行中同样写 checkpoint。

每一轮的结果目录里都是「本轮的清单」加「本轮的 checkpoint」，下一次续跑只要指向最新一轮的目录。

和备份相比只少一步：备份会把本轮清单归档到备份桶，check-file 不归档。

### 4.5 输出目录不带时间戳时

`output_dir_timestamp: false` 时，各轮共用同一个结果目录。这时续跑的第 4 步是把目录里的清单原地换成剩下的行，顺序和备份一样：

1. 把剩下的行写成 `check_list.txt.tmp`，并写到磁盘。
2. 删除目录里的 `check_checkpoint.txt`，并让这次删除落到磁盘。
3. 把 `check_list.txt.tmp` 改名为 `check_list.txt`。

先删 checkpoint、再换清单，是为了不让一个旧的 checkpoint 指向一份新的清单。例：旧 checkpoint 说「前 50000 行做完了」，而新清单是从第 50001 行开始的，留着它，下一次续跑就会跳过新清单里 50000 行没做过的对象。

### 4.6 和扫描共用一个输出目录

check-file 和扫描的结果都写在 `output_dir` 下。不带时间戳时两种运行会写进同一个目录，所以它们的文件名不能相同：扫描写 `list_checkpoint.txt`，check-file 写 `check_list.txt` 和 `check_checkpoint.txt`，互不覆盖。check-file 的结果文件照旧是追加写。

## 5. 为什么不会漏

一行被漏掉，只有一种可能：它所在的行没有处理完，续跑时却被跳过了。下面三条规则排除这种可能，和备份的相同。

1. **一行只有交出了结果才算处理完。** worker 在这一行的结果交给输出之后，才报告「这一行处理完了」。坏行在写进 `parse_failed.txt` 之后报告。
2. **checkpoint 只会记到「前面全都处理完」的位置。** 行号记录器记着 N，以及 N 之后已经处理完的那些行。只有第 N+1 行处理完，N 才加一。
3. **先写结果文件，再写 checkpoint。** 结果行交给输出之后，会先留在内存的缓冲里，最多 3 秒。如果先写 checkpoint，这 3 秒里的结果行被杀时还没有写进文件，续跑时这些行会被跳过，而它们是干净、损坏还是失败，没有任何记录。

进程被杀时可能落在任意两步之间，每一种情况都是「多做」而不是「漏做」：

| 被杀的时刻 | 盘上留下什么 | 续跑时 |
|---|---|---|
| 两次 checkpoint 之间 | 上一个 checkpoint | 从上一个 checkpoint 之后重做，最多一个间隔的工作量 |
| 结果文件已写盘，checkpoint 还没写 | 上一个 checkpoint | 同上 |
| 正在写 checkpoint | 上一个完整的 checkpoint（新的一份写完才改名） | 同上 |
| 第一次 checkpoint 之前 | 没有 `check_checkpoint.txt` | 当作 N 是 0，整个清单重做 |
| 正在复制清单，或正在生成续跑的清单 | 没有 `check_list.txt`，只有 `.tmp` | 报错，用原始清单重新开始 |

## 6. 被杀之后会重复处理什么

最后一个 checkpoint 之后已经处理过的行，续跑时会再做一遍，量最多是一个间隔里处理的行：

- 干净的行会再查一次，结果相同。
- 失败的行（`check_failed.txt`、`mp_check_failed.txt`）会重试一次。checkpoint 之前的失败行不会被重试。
- 落在 `mp.txt` 的行会再记录一次。

check-file 有一条是它特有的：对象在两轮之间被改写的话，第二轮按它现在的样子查（HEAD 之后先比 ETag）。这和把这一行重新跑一遍的结果一样。

## 7. 出错时

- **上一轮目录里没有 `check_list.txt`**（目录传错了，或上一轮在复制完清单之前就被杀了）：打印一行说明，退出码 1，不处理任何对象。这时用原始清单重新运行 `-check-file`。
- **`check_checkpoint.txt` 的内容不是一个行号，或者比清单的行数还大**：报错退出，不猜测它的意思。删掉这个文件再续跑，会从清单的第 1 行重做，不会漏。
- **写结果文件失败**（磁盘满等）：这一次不写 checkpoint，在 run.log 里记一条错误，检查照常进行。
- **复制清单或生成续跑的清单失败**：删掉 `.tmp` 文件，报错退出，不处理任何对象。
- **输入清单读不出来**：和现在一样，已读入的行照常处理、汇总照常打印，然后进程以退出码 1 结束。读出错之前的行里已经处理完的，会记进最后一个 checkpoint；续跑时从它之后开始，会再遇到那一行、再报一次错。

## 8. 参数、配置、文件

**参数**

```
-check-file <清单>       # 和现在一样；结果目录里多了一份清单副本和 checkpoint
-resume-check <目录>     # 上一轮 -check-file 或 -resume-check 运行的结果目录；从那一轮 checkpoint 之后的那一行接着查
-resume-list <目录>      # 以前指定快照文件，现在指定上一轮扫描运行的结果目录；工具读其中的 list_checkpoint.txt
```

**`-resume-list` 改成指定目录。** 以前的写法是 `-resume-list <目录>/check_checkpoint.txt`，现在是 `-resume-list <目录>`。目录里没有 `list_checkpoint.txt`、或者它读不了、有坏行，行为和现在快照读不了时一样：什么都不扫，打印汇总，退出码 1，run.log 里有一行说明。报错里有文件的完整路径，所以目录传错了一眼能看出来。改名之前被杀的扫描留下的快照叫 `journal.txt` 或 `check_checkpoint.txt`，要续跑它，先把文件改名成 `list_checkpoint.txt`。

`-resume-check` 的规则和 `-check-file` 相同：需要 `is_check=true`，和其他五个文件参数互斥。互斥的那六个是 `-check-file`、`-backup-file`、`-resume-check`、`-resume-backup`、`-list-file`、`-resume-list`。

**配置项**

| 字段 | 默认 | 说明 |
|---|---|---|
| `check_checkpoint_interval_sec` | `60` | check-file 模式写 checkpoint 的间隔（秒）。不配或配 0 取默认值，负值启动报错。含义变了，见第 1 节 |
| `list_checkpoint_interval_sec` | `3600` | 扫描写快照的间隔（秒），就是原来的 `check_checkpoint_interval_sec`。规则不变 |

**check-file 结果目录里新增的文件**

| 文件 | 内容 |
|---|---|
| `check_list.txt` | 本轮打算检查的清单。第一次运行时是输入文件的副本；续跑时是上一轮清单里没做完的部分 |
| `check_checkpoint.txt` | 一个行号 N：本轮清单的第 1 行到第 N 行都已处理完 |

**扫描的文件改名**

| 原来 | 以后 |
|---|---|
| `check_checkpoint.txt` | `list_checkpoint.txt` |
| `check_checkpoint.txt.tmp` | `list_checkpoint.txt.tmp` |

旧名字的快照文件格式没有变。但 `-resume-list` 现在只认目录里的 `list_checkpoint.txt`，旧文件要先用这个名字才能续跑。

**run.log 配置快照里新增一行**：`resume_check: <目录>`，和 `resume_backup:`、`resume_list:` 并列。

## 9. 代码怎么组织（实现者的决定）

- **A、B 分开提交。** 先把扫描的两个名字改成 `list_*`、`-resume-list` 改成指定目录，一起提交；再给 check-file 加上 `check_*`。这样历史里 `check_checkpoint.txt` 的两个含义不混在一起。
- **`-resume-list` 不单独检查目录。** 备份在打开结果文件之前先检查上一轮目录里有没有 `backup_list.txt`，是因为共用目录时它不能动上一轮的文件。扫描的快照读不了时本来就不写快照、不动原来的文件，所以这里不加单独的检查，沿用现在的那条路：读不了就报错退出。
- **新函数 `runCheckFile`。** `-check-file` 和 `-resume-check` 都走它，就像 `-backup-file` 和 `-resume-backup` 都走 `runBackup`。`run()` 开头遇到 `-check-file` 就转给它，自己不再处理文件输入。`run()` 的参数不变，所以现有调用 `run()` 的测试不用改。
- **行号跟着任务走。** 现在检查 worker 从通道里拿到的是任务，不知道它来自第几行。check-file 改成传「任务加行号」，worker 在处理函数返回之后报告行号；扫描那条路不变。
- **备份的代码整理成两种模式共用。** 行号记录器、写 checkpoint 的循环、换清单的三个函数、读 checkpoint，原来名字里带 backup 的，改成通用的名字，多带几个参数：清单叫什么、checkpoint 叫什么、日志用哪个前缀（`check:` 或 `backup:`）。两个源文件的名字（`backup_checkpoint.go`、`backup_list.go`）不改。
- **check-file 的清单不归档。** 备份归档清单是因为它是「备份了哪些对象」的记录；check-file 的结果文件本身就是记录。
- **README 里求差集的做法保留，降为备用。** 它对没有 checkpoint 的运行仍然是正确的做法（这次改动之前被杀的那些）。README 和 `AGENTS.md` 里说明：有 checkpoint 的运行用 `-resume-check`。
- **用法提示里加 `-resume-check` 一行**，和 `-resume-backup` 那一行并列。
- **checkpoint 的行号是本轮清单的行号。** 续跑那一轮的清单是上一轮剩下的行，行号从 1 重新数。和备份一样。

## 10. 测试

每一条都是先写测试、看它失败再实现。

A（改名和指定目录）：

- 现有测试里扫描的快照文件名、配置项名、配置快照里的那一行，全部换成 `list_*`。
- `-resume-list` 给的是目录：现有传文件路径的测试改成传目录，行为不变；给一个没有 `list_checkpoint.txt` 的目录时运行失败、不列任何东西、不写快照。
- 真实命令行：`-resume-list` 带一个目录能通过参数检查，配置快照里 `resume_list:` 是那个目录；真实进程的杀掉续跑测试用目录续跑。

B（checkpoint 和续跑）：

- 配置：`check_checkpoint_interval_sec` 不配是 60，负值报错；配置快照里有这一行。
- 共用的代码整理之后，备份现有的测试原样通过。
- 用 check-file 的名字走一遍：结果目录里留下 `check_list.txt`；换清单时先删旧 checkpoint 再换；没有 checkpoint 时从第 1 行开始；缺清单、checkpoint 不是行号、checkpoint 超过行数时都报错。
- 整条流程：
  - `-check-file` 跑完后，结果目录里的 `check_list.txt` 和输入逐字节相同，`check_checkpoint.txt` 是清单的行数。
  - `-resume-check` 只查 checkpoint 之后的行：fake S3 收到的请求只有这些对象。
  - 续跑一轮已经做完的运行时不发任何请求。
  - 空清单可以运行。
  - 坏行算处理完：一个坏行不会挡住 checkpoint。
  - 输入读不出来时运行失败（现有的测试），结果目录里不留 `check_list.txt`。
- 真实进程：启动真正的二进制，在 check-file 中途 `kill -9`，用 `-resume-check` 续跑到同一个目录。核对被杀那一轮的 checkpoint 行号和结果文件对得上（失败的行也在内），续跑只查 checkpoint 之后的行，两轮合起来清单里每个对象都有定论。
- 真实命令行：`-resume-check` 被接受，配置快照里有 `resume_check:`；和其他文件参数互斥。

## 11. 文档

`AGENTS.md`（新的不变量、模块表、配置表、文件表、§7.4 和一节新的操作步骤）、`README.md`（参数表、配置表、新的一节「check-file 被中断后的续跑」）、`config.yaml`（新的配置项和它的注释）。
