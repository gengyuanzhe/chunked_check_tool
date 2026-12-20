# 多账户逐桶备份 实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 输入是扫描运行的目录，一次备份运行先把每个桶的损坏对象清单合并好，再按 `accounts` 逐个桶备份到它自己的备份桶；`-resume-dir` 只看备份目录里每个桶已有的文件，决定接着做、重试还是跳过。

**Architecture:** 备份一个桶的代码（`runBackup`）行为不变，内容移到多返回一份数据统计的 `backupBucket`。新文件 `batch_backup.go` 负责读扫描目录、合并清单、逐个桶处理、补完时的判断、`scan_dir.txt`、运行目录的 `run.log` 和汇总。按账户分组写汇总的那段从 `runScanBatch` 里提取出来，两种运行共用。

**Tech Stack:** Go 1.27，aws-sdk-go-v2，yaml.v3。

**Spec:** `../specs/2026-12-19-batch-backup-design.md`

## Global Constraints

- 备份一个桶的过程不改：HEAD、比 ETag、中转、比对 ETag、清单、行号记录、结果文件。`runBackup` 的参数和返回值不变；直接构造 `Config{BackupBucket: …}` 的现有测试不改。
- 不等扫描做完；不去重；不记 owner；不做恢复；不做旧配置兼容（`backup_bucket` 不再读）。
- 新的运行分两步：先把每个桶的清单都合并好，全部合并完才备份第一个桶。合并之后这次备份运行不再读扫描目录，补完只看备份目录。
- 新的运行按固定顺序：删掉每个桶目录里旧的 `.txt` 和 `.txt.tmp` → 写 `scan_dir.txt`（扫描目录的绝对路径）→ 打开 `run.log`、合并每个桶的清单 → 逐个桶备份。
- 判断一个备份运行的桶是否做完只看两样：`backup_checkpoint.txt` 的行号不小于 `backup_list.txt` 的行数；`backup_failed.txt` 为空或不存在。不新增用来判断的文件，`scan_dir.txt` 只记输入在哪里。
- 补完开始之前，这次执行要处理的每个桶的目录里都必须有 `backup_list.txt`，否则报错退出、不处理任何桶、不动任何文件。
- 补完时先在 `run.log` 里（和终端上）说明对一个桶做什么，写法仿照扫描运行补完时的那几行：接着做之前 `bucket=X backup: go on from row N`（N 是它从清单的第几行开始），重试一轮之前 `bucket=X backup: new round from backup_failed.txt`。
- 每个桶在一次执行里只有一个配置快照和一个汇总（和扫描运行相同）。备份是这个桶唯一的一步，两样都由它自己打印。
- 注释别写太多：每个函数一两句，测试用例靠名字表达；格式和取舍写进 `AGENTS.md`、`README.md` 各一处（用户 2026-12-19 定）。
- 重试一轮的清单用 `putRunList` 写；先写新清单，再删 `backup_failed.txt`。
- 参数顺序：`-c -bkt`、`-list-file`、`-check-file`、`-backup-file`、`-backup-dir`、`-resume-list`、`-resume-dir`、`-resume-check`、`-resume-backup`。原有六个单桶参数必须和 `-bkt` 一起用。
- 用的词：`not_backed_up`、`=== backup accounts ===`、`scan_dir.txt`、`-backup-dir`。`run.log` 里各种行的写法见设计文档第 8、10 节。
- 每个任务单独提交到当前分支，不 push。`git add` 只加本任务列出的文件。
- 分支 `worktree-batch-backup` 已经变基到 `main` 的 `73fe08f`，它带着扫描运行后来加的两处改动（`ownerIds.txt`、失败行带 owner），本计划里的行号按这个版本写。做完之后如果 `main` 又往前走了，先变基再并回去。动 `batch.go` 时只做本任务列出的改动。
- Go 命令在 `chunked_check_tool/` 下执行，`git` 命令在仓库根执行。

## Review Focus

- 备份运行在清单合并完之前被杀（有的桶没有 `backup_list.txt`）：`-resume-dir` 报错并给出重新开始的命令，一个请求都不发，不动任何文件（Task 6 `TestResumeBackupRefusesARunWhoseListsAreNotAllBuilt`）。
- `backup_failed.txt` 是空文件：算没有失败，桶记 `skipped`（Task 6 `TestResumeBackupTreatsAnEmptyFailuresFileAsNoFailure`）。
- 扫描目录里该是 `corrupted_objects.txt` 的位置上是一个目录：读出错，整次运行停下，一个对象都不备份，也不写出半份清单（Task 3 `TestMergeScanRowsLeavesNoListWhenAFileCannotBeRead`、Task 4 `TestBackupBatchStopsWhileMergingAndBacksNothingUp`）。
- 清单里有一行的桶名不是这个桶（扫描目录被手工改过）：这一行进 `parse_failed.txt`，别的行照常备份（Task 4 `TestBackupBatchPutsARowOfAnotherBucketIntoParseFailed`）。
- 备份桶拒绝写入（403）：清单归档那一步就失败，桶记 `not_backed_up`（Task 4 `TestBackupBatchReportsABucketWhoseBackupBucketRefusesWrites`）。

---

### Task 1: 配置：`backup_buckets`

**Files:**
- Modify: `config.go:118`（`BackupBucket`）、`config.go:405-415`（`forBucket`）、`config.go:400` 之后（新函数）
- Modify: `main.go:77-85`（单桶备份参数的用法检查）
- Test: `config_test.go:221-262`（两个旧测试）；`main_backup_test.go:323`、`backup_resume_kill_test.go:228`（配置里的 `backup_bucket:`）；`command_line_test.go`（一条）

**Interfaces:**
- Produces: `Config.BackupBuckets map[string]string`（yaml `backup_buckets`，源桶名 → 备份桶名）。
- Produces: `Config.BackupBucket` 的 yaml 标签改成 `-`；`forBucket` 把 `BackupBuckets[bucket]` 填进去。
- Produces: `func (cfg *Config) checkBackupBuckets() error`。整份映射的两个检查：两个源桶映射到同一个备份桶；备份桶是 `accounts` 里的桶。值为空的条目跳过。按源桶名排序后检查，报错稳定。单桶的 `-backup-file`、`-resume-backup` 在 `main` 里、写任何文件之前也调用它，出错按用法错误退出。

- [ ] **Step 1: 写失败的测试**

  | 测试 | 断言 |
  |---|---|
  | `TestLoadConfig_BackupBuckets` | 配置里 `backup_buckets:` 写了 `ab: ab_backup`、`cd: cd_backup`，`accounts` 里有 ab、cd、ef。`cfg.BackupBuckets["ab"] == "ab_backup"`；`cfg.forBucket("ab").BackupBucket == "ab_backup"`；`cfg.forBucket("ef").BackupBucket == ""`；`cfg.BackupBucket == ""`。不写 `backup_buckets` 时 `len(cfg.BackupBuckets) == 0` |
  | `TestCheckBackupBucketsRefusesATargetUsedTwice` | ab、cd 都映射到 `same`：错误里有 `ab`、`cd`、`same` |
  | `TestCheckBackupBucketsRefusesATargetThatIsASourceBucket` | ab 映射到 cd（`accounts` 里有 cd），以及 ab 映射到 ab：两种都报错，错误里有那个备份桶名 |
  | `TestCheckBackupBucketsAcceptsWhatItShould` | 三个源桶映射到三个不同的、都不是源桶的备份桶：返回 nil。没有条目的源桶、值为空的条目不报错 |
  | `TestCommandLineChecksTheMappingForASingleBucketBackup`（`command_line_test.go`） | 账户下有 ab、cd，映射是 `ab: cd`。`-bkt ab -backup-file <path>`：退出码 2，输出里有 `cd`，没有 `=== config ===` |

  旧的 `TestLoadConfig_BackupBucket`、`TestLoadConfig_BackupBucketDefaultEmpty` 删掉，由表里第一个代替。

- [ ] **Step 2: 跑测试确认失败**

  运行：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run 'TestLoadConfig_BackupBuckets|TestCheckBackupBuckets|TestCommandLineChecksTheMapping' .`
  预期：编译不过（`BackupBuckets`、`checkBackupBuckets` 未定义）。

- [ ] **Step 3: 实现**

  - `config.go`：加字段；`forBucket` 里 `bcfg.BackupBucket = cfg.BackupBuckets[bucket]`；加 `checkBackupBuckets`。
  - `main.go`：单桶备份参数发现 `cfg.BackupBucket == ""` 时，错误写成 `usage: -backup-file / -resume-backup need a backup bucket for bucket %q in backup_buckets`；之后调用 `cfg.checkBackupBuckets()`，出错时打印 `usage: …` 并以退出码 2 退出。
  - 两处测试配置里的 `backup_bucket: dstbucket` 改成 `backup_buckets: {srcbucket: dstbucket}`。

- [ ] **Step 4: 跑测试确认通过**

  运行：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race ./...`
  预期：全部 PASS。

- [ ] **Step 5: 提交**

  ```bash
  git add chunked_check_tool/config.go chunked_check_tool/config_test.go chunked_check_tool/main.go chunked_check_tool/main_backup_test.go chunked_check_tool/backup_resume_kill_test.go chunked_check_tool/command_line_test.go
  git commit -m "feat(config): backup_buckets map each source bucket to its own backup bucket"
  ```

### Task 2: 备份多返回一份统计

**Files:**
- Modify: `main.go:563-674`（`runBackup`）
- Modify: `stats.go:257`（`snapshotValues`）
- Test: `scan_bucket_test.go`

**Interfaces:**
- Produces: `func backupBucket(cfg *Config, bucket, backupFile, resumeBackup string, stdout io.Writer) (StatsSnapshot, error)`。`runBackup` 的参数和返回值不变，改为调用它。
- Produces: `snapshotValues` 的 `ModeBackup` 分支：`read=%d backup_ok=%d backup_failed=%d backup_mismatch=%d parse_failed=%d total_sec=%.2f`。

- [ ] **Step 1: 写失败的测试**

  | 测试 | 断言 |
  |---|---|
  | `TestBackupBucketReturnsItsSummaryNumbers` | 照 `TestScanBucketReturnsItsSummaryNumbers` 写，用 `fakeBackupS3Server` 和一个对象的清单。返回的 `ReadLines`、`BackupOk` 是 1，其余是 0，和它打印的汇总相同 |
  | `TestBackupBucketReturnsNoNumbersWhenItCannotStart` | `Endpoints` 是 `127.0.0.1:1`：返回的错误含 `preflight`，统计是零值 |
  | `TestSnapshotValuesMatchTheSummary`（改） | 模式列表加上 `ModeBackup`；统计里加一次 `IncrBackupOk`、`IncrBackupFailed`、`IncrBackupMismatch`、`IncrParseFailed` |

- [ ] **Step 2: 跑测试确认失败**

  运行：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run 'TestBackupBucketReturns|TestSnapshotValuesMatchTheSummary' .`
  预期：编译不过（`backupBucket` 未定义）。

- [ ] **Step 3: 实现**

  `runBackup` 的内容原样移到 `backupBucket`，最后 `return stats.Snapshot(), srcErr`；`runBackup` 调用它并只返回错误。

- [ ] **Step 4: 跑测试确认通过**

  运行：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race ./...`
  预期：全部 PASS。

- [ ] **Step 5: 提交**

  ```bash
  git add chunked_check_tool/main.go chunked_check_tool/stats.go chunked_check_tool/scan_bucket_test.go
  git commit -m "refactor: a backup hands back its numbers"
  ```

### Task 3: 读扫描目录，合并一个桶的清单

**Files:**
- Create: `batch_backup.go`（本任务只有两个常量和两个函数）
- Modify: `batch.go:496-521`（`copyWholeRows`）、`batch.go:479`（它在 `startRecheckRound` 里的调用）
- Test: `batch_backup_test.go`（新）

**Interfaces:**
- Produces: `const corruptedObjectsName = "corrupted_objects.txt"`、`const corruptedMpName = "corrupted_mp.txt"`。
- Produces: `func mergeScanRows(dir, scanBucketDir string) error`。把 `scanBucketDir` 下每个子目录（`os.ReadDir` 的顺序）里的这两个文件用 `putRunList(dir, backupRunFiles, …)` 写成 `dir/backup_list.txt`，先 `corrupted_objects.txt` 后 `corrupted_mp.txt`，文件不存在就跳过；桶目录不存在时写出空清单；最后一行没有换行符的丢掉，在 `dir/run.log` 记一行；任何一步出错都返回错误，不留 `backup_list.txt`。
- Produces: `func scanNotFinishedReason(scanBucketDir string) string`。扫描做完（`scanBucketDone`）时返回空串；否则返回下面四条里遇到的第一条：
  - `no results of a scan in <scanBucketDir>`（没有桶目录）
  - `the listing of its scan is not done`（有桶目录，但 `list_checkpoint.txt` 不是空文件或者不存在）
  - `objects whose check failed are not rechecked`
  - `a recheck of its scan is in progress`
- Produces: `func copyWholeRows(w *bufio.Writer, path, bucketDir, round string) error`。`round` 说丢掉的行留给什么，写进记录：扫描传 `"the recheck"`，备份传 `"the retry"`。

- [ ] **Step 1: 写失败的测试**（`batch_backup_test.go`，用 `batch_test.go` 里的 `put`、`readFile`）

  | 测试 | 断言 |
  |---|---|
  | `TestMergeScanRowsJoinsTheCorruptedFilesOfEveryOwner` | 桶目录下有 `_unknown/corrupted_objects.txt`（1 行）、`alice/corrupted_objects.txt`（2 行）、`alice/corrupted_mp.txt`（1 行），以及文件 `run.log`、空的 `list_checkpoint.txt`。`backup_list.txt` 的内容逐字节等于这 4 行按 `_unknown`、`alice` 的普通行、`alice` 的多段行的顺序接起来 |
  | `TestMergeScanRowsMakesAnEmptyListWithoutRows` | 表：桶目录下只有一个空的 owner 目录和 `run.log`；桶目录不存在。两种情况 `backup_list.txt` 都存在且是空文件，返回 nil |
  | `TestMergeScanRowsDropsATornLastRow` | `alice/corrupted_objects.txt` 是两整行加半行：清单里只有两整行；`dir/run.log` 有一行含 `torn row` 和 `the retry`，没有含 `recheck` 的行 |
  | `TestMergeScanRowsLeavesNoListWhenAFileCannotBeRead` | `alice/corrupted_objects.txt` 是一个目录：返回错误；`backup_list.txt` 不存在 |

  `TestScanNotFinishedReason`：表驱动，`want` 依次是上面四条和空串。

  | 桶目录里的情况 | 返回 |
  |---|---|
  | 目录不存在 | 第 1 条 |
  | 有目录，没有 `list_checkpoint.txt` | 第 2 条 |
  | `list_checkpoint.txt` 不是空的 | 第 2 条 |
  | `list_checkpoint.txt` 是空的，`check_failed.txt` 有 1 行 | 第 3 条 |
  | 同上但没有失败文件；`check_list.txt` 2 行、`check_checkpoint.txt` 是 `1` | 第 4 条 |
  | `list_checkpoint.txt` 是空的，没有别的 | `""` |

- [ ] **Step 2: 跑测试确认失败**

  运行：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run 'TestMergeScanRows|TestScanNotFinishedReason|TestResumeDropsATornRow' .`
  预期：编译不过（`mergeScanRows` 等未定义）。现有的 `TestResumeDropsATornRowOfTheFailuresFile` 在实现后必须仍然通过。

- [ ] **Step 3: 实现**

  按 Interfaces 写。`mergeScanRows` 读文件时只调 `copyWholeRows`，不解析行、不发给存储任何请求。

- [ ] **Step 4: 跑测试确认通过**

  运行：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race ./...`
  预期：全部 PASS。

- [ ] **Step 5: 提交**

  ```bash
  git add chunked_check_tool/batch_backup.go chunked_check_tool/batch_backup_test.go chunked_check_tool/batch.go
  git commit -m "feat: a bucket's backup list is the corrupted rows of its scan directory"
  ```

### Task 4: 新的备份运行

**Files:**
- Modify: `batch_backup.go`
- Modify: `batch.go:65-98`（`bucketResult`、`lines()`）、`batch.go:218-246`（提取汇总）、`batch.go:708-711`（`isScanRunDir`）、`batch.go:423-432`（`scanStopped` 的注释）
- Test: `batch_backup_test.go`

**Interfaces:**
- Consumes: Task 1 的 `forBucket`、`checkBackupBuckets`；Task 2 的 `backupBucket`、`snapshotValues`；Task 3 的全部；现有的 `putRunList`、`countRows`、`readCheckpoint`、`scanStopped`、`noteInBucketLog`、`accountLine`、`logBatchf`、`errorOnOneLine`。
- Produces: `const backupAccountsMarker = "=== backup accounts ==="`、`const scanDirName = "scan_dir.txt"`、`const statusNotBackedUp = "not_backed_up"`。
- Produces: `type backupState struct{ Rows, Checkpoint int64; Failed bool }` 和 `func readBackupState(bucketDir string) (st backupState, hasList bool, err error)`。`Failed` 是 `backup_failed.txt` 存在且不为空。
- Produces: `func isBackupRunDir(dir string) bool`。`isScanRunDir` 改成同样的判断：`run.log` 里有一行去掉开头的时间和空格之后正好是那个标记。
- Produces: `func writeScanDir(dir, scanDir string) error`（临时文件改名）、`func scanDirOf(dir string) string`（读 `scan_dir.txt` 的内容，去掉末尾的换行；读不出来返回空串。只用来在没有清单、要给出重新开始的命令时带上扫描目录）。
- Produces: `func clearBackupResults(bucketDir string) error`。删桶目录根下的 `*.txt`、`*.txt.tmp`；目录不存在时什么都不做。
- Produces: `func mergeBucketList(bucket, dir, scanDir string) (scanUnfinished string, err error)`。建桶目录 `<dir>/<bucket>`；`scanNotFinishedReason(filepath.Join(scanDir, bucket))` 的结果作为第一个返回值；`mergeScanRows`；原因非空时用 `noteInBucketLog` 在桶的 `run.log` 里记一行，内容含原因和 `-bkt <bucket> -backup-dir <scanDir>`。
- Produces: `func backupWithBucketLog(bcfg *Config, bucket, bucketDir, cfgPath string, stdout, stderr io.Writer) (StatsSnapshot, error)`。照 `scanWithBucketLog` 里 `alone` 为真的情况：打开桶目录的 `run.log`、切换 `log` 包的输出、打配置快照，然后 `backupBucket(bcfg, bucket, "", bucketDir, bucketOut)`（它自己打印汇总）。
- Produces: `func backUpBucket(bcfg *Config, bucket, bucketDir, cfgPath string, stdout, stderr io.Writer) (bucketResult, error)`。读清单的状态；清单没有行时记一行数字都是 0 的 `ok` 结果；有行而 `bcfg.BackupBucket == ""` 时记 `not_backed_up`，错误是 `backup_buckets has no backup bucket for bucket %s, which has %d rows to back up`；否则备份，出错交给 `scanStopped`，结果行按 `readBackupState` 定 `ok` 还是 `failed`。
- Produces: `bucketResult` 多两个字段：`Backup *StatsSnapshot`、`ScanUnfinished string`（`lines()` 写 `scan not finished` 那一行时还要知道扫描目录，可以再加一个字段放它）。`lines()` 多两种行：`bucket=X backup <ok|failed> <数字>`（`snapshotValues(*r.Backup, ModeBackup)`）和 `bucket=X not_backed_up err=…`；`ScanUnfinished` 非空时在结果行前面加一行 `bucket=X scan not finished: <原因>; the rows read are those the scan had written so far — back the bucket up again with -bkt <桶名> -backup-dir <扫描目录> once its scan is finished`。
- Produces: `func logGroupedResults(w io.Writer, accounts []Account, results []bucketResult) (processed, notOK int)`。从 `runScanBatch` 里提出来的那段：按账户分组写每个桶的行，返回桶数和不是 ok 的个数。`runScanBatch` 改为调用它，末行照旧自己写。
- Produces: `func runBackupBatch(cfg *Config, buckets []string, dir, scanDir string, resume bool, cfgPath string, stdout, stderr io.Writer) error`。打开 `run.log`，写 `=== backup accounts ===`、账户各行、`run=new dir=<dir> scan_dir=<scanDir>`（`resume` 为真时是 `run=resume`），然后分两步。本任务只实现 `resume` 为假：
  - 合并清单：对每个桶调 `mergeBucketList`。出错就记 `bucket=X stopped err=…` 并返回错误，这时还没有备份任何对象。原因非空时立刻记一行 `bucket=X scan not finished: …`，并把它留到这个桶的结果里（`ScanUnfinished`）。这一步里不记 `bucket=X start`。
  - 逐个桶备份：对每个桶记 `bucket=X start`，调 `backUpBucket`。要整次运行停下的错误记成 `bucket=X stopped err=…` 后返回；否则记 `lines()` 的最后一行（结果行，不再重复 `scan not finished`）。

  最后写汇总（每个桶用 `lines()`），末行 `buckets=N ok=A not_ok=B scan_unfinished=K`。有桶不是 ok 时返回 `%d of %d buckets are not ok; to finish them run again with -resume-dir %s`。它像 `runScanBatch` 那样建一个 `note`（往 `run.log` 和终端写一行），Task 6 的补完用它写「做之前先说明」的那两行。
- Produces: `func startBackupBatch(cfg *Config, onlyBucket, backupDir, cfgPath string, stdout, stderr io.Writer) error`。依次：`cfg.buckets(onlyBucket)`；`isScanRunDir(backupDir)` 不成立就报 `-backup-dir %s: not the output directory of a scan run (its run.log has no account list)`；桶名是 `run.log`、`scan_dir.txt` 时拒绝，说法照 `runScanBatch` 的那一句；`checkBackupBuckets`；`filepath.Abs(backupDir)`；建目录；每个桶 `clearBackupResults`；`writeScanDir`；`runBackupBatch(…, resume=false)`。前面任何一步出错时不在 `cfg.BackupOutputDir` 里留下文件。

- [ ] **Step 1: 写失败的测试**（`batch_backup_test.go`）

  假 S3 和辅助函数先写好，后面的任务也用：

  ```go
  // batchBackupS3 serves the source buckets of a backup run and their backup
  // buckets: the ?location= probe, HEAD of a bucket and of an object, ranged
  // GET, and PUT into a backup bucket (the list archive and a regular relay).
  // Multipart uploads are not served: these tests use regular objects only.
  // It records the access key of each request per bucket, what was put into
  // each backup bucket, the list archives, and the GETs of each object. The
  // GET of one chosen object can be held (see hold).
  type batchBackupS3 struct {
      *httptest.Server
      mu        sync.Mutex
      objects   map[string]map[string]string // source bucket → key → content
      backups   map[string]bool               // the backup buckets
      refuse    map[string]bool               // the HEAD of the bucket answers 404
      failHEAD  map[string]bool               // the HEAD of the bucket answers 500
      refusePut map[string]bool               // a write into the backup bucket answers 403
      missing   map[string]bool               // "<bucket>/<key>": the object is not there
      aks       map[string][]string           // bucket → the access key of each request
      relayed   map[string]map[string]string  // backup bucket → key → content
      listPuts  map[string][]string           // backup bucket → the archive keys
      downloads map[string]int                // "<bucket>/<key>" → GETs
  }

  func newBatchBackupS3(t *testing.T, objects map[string]map[string]string, backups []string) *batchBackupS3
  func (f *batchBackupS3) host() string
  func (f *batchBackupS3) keysOf(bucket string) []string
  func (f *batchBackupS3) relayedOf(bucket string) map[string]string
  func (f *batchBackupS3) hold(bucket, key string) // 这个对象的 GET 等到 endHold
  func (f *batchBackupS3) endHold()
  func (f *batchBackupS3) isHolding() bool

  // backupBatchConfig is a Config over the accounts of twoAccounts() (ab and
  // cd under A1, ef under A2), ab_backup/cd_backup/ef_backup as the backup
  // buckets, whose backup run goes into dir.
  func backupBatchConfig(f *batchBackupS3, dir string) *Config
  // scanRows makes scanDir the directory of a scan run in which bucket has
  // the given rows under <owner>/corrupted_objects.txt; scanDone marks the
  // bucket's listing as finished with an empty list_checkpoint.txt.
  func scanRows(t *testing.T, scanDir, bucket, owner string, rows string)
  func scanDone(t *testing.T, scanDir, bucket string)
  // startBackupBatchRun starts a backup run and returns the text of the run's run.log and its error.
  func startBackupBatchRun(t *testing.T, cfg *Config, onlyBucket, backupDir string) (string, error)
  ```

  测试里的对象：ab 有 `k1`、`k2`、`k3`，cd 没有，ef 有 `k1`、`k2`。行用 `batch_test.go` 的 `row(bucket, key, body)`。

  | 测试 | 断言 |
  |---|---|
  | `TestBackupBatchBacksUpEveryBucketFromTheScanRun` | ab 的 3 行分在 `alice`（k1、k2）和 `_unknown`（k3），ef 的 2 行在 `bob`，三个桶都 `scanDone`。`ab/backup_list.txt` 是 `row(ab,k3)+row(ab,k1)+row(ab,k2)`；`cd/backup_list.txt` 是空文件；`ef/backup_list.txt` 是 ef 的 2 行。`ab_backup` 里有 ab 的 3 个对象、`ef_backup` 里有 ef 的 2 个，内容和源对象相同，`cd_backup` 是空的。发往 ab、cd、ab_backup、cd_backup 的请求都是 `A1` 签的，发往 ef、ef_backup 的是 `A2`。`listPuts["ab_backup"]`、`listPuts["ef_backup"]` 各有一个 `.backup_lists/backup_list_` 开头的键，`listPuts["cd_backup"]` 是空的 |
  | `TestBackupBatchBuildsEveryListBeforeItBacksUpTheFirstBucket` | 扣住 ab 的 k1 的 GET。扣住期间：`ab/`、`cd/`、`ef/` 三个目录里都有 `backup_list.txt`，内容分别是 ab 的 3 行、空、ef 的 2 行；`run.log` 里有 `bucket=ab start`，没有 `bucket=cd start`。放开后运行成功 |
  | `TestBackupBatchWritesTheRunLog` | 同第一个测试的数据。`run.log` 第一行以 ` === backup accounts ===` 结尾；有一行是 `<时间> run=new dir=<dir> scan_dir=<scanDir>`；依次有 `bucket=ab start`、`bucket=ab backup ok read=3 backup_ok=3 backup_failed=0 backup_mismatch=0 parse_failed=0 total_sec=`、`bucket=cd start`、`bucket=cd backup ok read=0 backup_ok=0 backup_failed=0 backup_mismatch=0 parse_failed=0 total_sec=0.00`、ef 的 `read=2 backup_ok=2` 那一行。`=== batch summary ===` 之后是 `account=0 ak=A1 sk=*** buckets=[ab, cd]`、ab 和 cd 的行、`account=1 …buckets=[ef]`、ef 的行，最后一行是 `buckets=3 ok=3 not_ok=0 scan_unfinished=0`。整个文件里没有 `[progress]`。返回 nil |
  | `TestBackupBatchBucketDirectoryHoldsWhatASingleBucketBackupWrites` | `ab/` 里有 `run.log`（含 `=== config ===` 和 `=== summary ===`）、`backup_list.txt`、内容是 `3\n` 的 `backup_checkpoint.txt`、3 行的 `backup_ok.txt`；没有 `backup_list.txt.tmp` |
  | `TestBackupBatchOnlyBucket` | 带 `-bkt ef`：没有 `ab/` 目录，ab 没有收到请求，`run.log` 里没有 `bucket=ab`，末行是 `buckets=1 ok=1 not_ok=0 scan_unfinished=0` |
  | `TestBackupBatchNotesABucketWhoseScanIsNotFinished` | ab 不 `scanDone`，cd、ef 做完。`run=new …` 那一行之后、第一行 `bucket=ab start` 之前有一行 `bucket=ab scan not finished: the listing of its scan is not done; the rows read are those the scan had written so far — back the bucket up again with -bkt ab -backup-dir <scanDir> once its scan is finished`；从 `bucket=ab start` 到 `=== batch summary ===` 之间没有这种行；汇总里 ab 的结果行前面有这一行；末行 `… scan_unfinished=1`；`ab/run.log` 里有一行含 `not finished` 和 `-bkt ab -backup-dir <scanDir>`；ab 的 3 个对象都在 `ab_backup` 里；返回 nil |
  | `TestBackupBatchReportsABucketWithoutABackupBucket` | 映射里没有 ef 和 cd。`bucket=ef not_backed_up err=backup_buckets has no backup bucket for bucket ef, which has 2 rows to back up`；cd 仍是 `read=0` 的 `ok` 行；ef 的清单（2 行）在，ef 没有收到请求；返回的错误是 `1 of 3 buckets are not ok; to finish them run again with -resume-dir <dir>` |
  | `TestBackupBatchGoesOnPastABucketTheStorageRefuses` | `refuse["ab"]`、`failHEAD["ef"]`：`bucket=ab not_backed_up err=`、`bucket=ef not_backed_up err=`；cd 是 `ok`（清单是空的桶不接触存储）；错误是 `2 of 3 buckets are not ok; …` |
  | `TestBackupBatchReportsABucketWhoseBackupBucketRefusesWrites` | `refusePut["ab_backup"]`：`bucket=ab not_backed_up err=` 那一行里有 `upload backup list to ab_backup/`；`ab_backup` 是空的，`ab/backup_failed.txt` 不存在或者是空文件；ef 是 `ok`；错误是 `1 of 3 buckets are not ok; …` |
  | `TestBackupBatchStopsWhenTheStorageDoesNotAnswer` | `cfg.Endpoints = []string{"127.0.0.1:1"}`：返回的错误含 `preflight`；`run.log` 有 `bucket=ab start`、`bucket=ab stopped err=`，没有 `bucket=cd start`、没有 `=== batch summary ===` |
  | `TestBackupBatchStopsWhileMergingAndBacksNothingUp` | 扫描目录里 `cd/alice/corrupted_objects.txt` 是一个目录：返回错误；`run.log` 有 `bucket=cd stopped err=`，没有任何 `bucket=X start`，没有汇总；假 S3 没有收到任何请求；`ab/backup_list.txt` 在（ab 排在 cd 前面，已经合并好），`cd/backup_list.txt`、`ef/backup_list.txt` 不存在 |
  | `TestBackupBatchChecksTheMappingBeforeItWrites` | ab、cd 都映射到 `same`：返回 `checkBackupBuckets` 的错误；`cfg.BackupOutputDir` 没有被创建；没有请求 |
  | `TestBackupBatchRefusesABucketNamedLikeTheRunsOwnFiles` | 表：桶名是 `run.log`、`scan_dir.txt`。返回的错误含 `bucket "<桶名>"` 和 `the run's own`；没有请求；目录没有被创建 |
  | `TestBackupBatchRefusesADirectoryThatIsNotAScanRun` | 表：`backupDir` 里没有 `run.log`；`backupDir` 是一次备份运行的目录（先跑成一次，再把它的目录当成 `backupDir`）。两种都返回含 `not the output directory of a scan run` 的错误，没有请求 |
  | `TestBackupBatchWritesTheScanDirBeforeTheRunIsKnown` | 照 `TestScanBatchWritesThePrefixBeforeTheRunIsKnown`：`run.log` 的位置上放一个目录。运行报错，但 `scan_dir.txt` 已经写出，内容是 `scanDir`；`isBackupRunDir(dir)` 是 false |
  | `TestBackupBatchIsKnownByItsLog` | 跑成一次之后：`isBackupRunDir(dir)` 真、`isScanRunDir(dir)` 假；扫描目录相反；只有 `scan_dir.txt` 的目录两种都是假 |
  | `TestBackupBatchClearsTheOldResultsOfABucket` | 运行前 `ab/` 里有内容是 `stale` 的 `backup_list.txt`、`backup_ok.txt`、`backup_failed.txt`、`stale.txt.tmp`，内容是 `1` 的 `backup_checkpoint.txt`，内容是 `keep` 的 `backup_failed.log`。运行后 `ab/` 下没有文件含 `stale`，`backup_failed.log` 仍是 `keep`，ab 的 3 个对象在 `ab_backup` 里，末行 `ok=3` |
  | `TestBackupBatchPutsARowOfAnotherBucketIntoParseFailed` | `ab/alice/corrupted_objects.txt` 是 `row(ab,k1)+row(ab,k2)+row(cd,k1)`（假 S3 的 cd 里有 k1）。`ab/backup_ok.txt` 是 ab 的两行，`ab/parse_failed.txt` 是 cd 的那一行，`cd_backup` 是空的；结果行是 `bucket=ab backup ok read=3 backup_ok=2 backup_failed=0 backup_mismatch=0 parse_failed=1 total_sec=` |

- [ ] **Step 2: 跑测试确认失败**

  运行：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run 'TestBackupBatch' .`
  预期：编译不过（`startBackupBatch`、`isBackupRunDir` 等未定义）。

- [ ] **Step 3: 实现**

  按 Interfaces 写。提取 `logGroupedResults` 时 `runScanBatch` 的行为不变：`TestScanBatch*`、`TestResume*` 一个都不改。`scanStopped` 只改注释，让它也说备份。

- [ ] **Step 4: 跑测试确认通过**

  运行：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race ./...`
  预期：全部 PASS。

- [ ] **Step 5: 提交**

  ```bash
  git add chunked_check_tool/batch_backup.go chunked_check_tool/batch_backup_test.go chunked_check_tool/batch.go
  git commit -m "feat: a backup run backs up the buckets of a scan run one after another"
  ```

### Task 5: 命令行：`-backup-dir`

**Files:**
- Modify: `main.go:20-137`（参数、互斥、用法检查、分发）、`main.go:149-158`（`printUsage`）
- Test: `command_line_test.go`

**Interfaces:**
- Consumes: Task 4 的 `startBackupBatch`。
- Produces: `-backup-dir <dir>`。可以不带 `-bkt`；和其他指定文件或目录的参数互斥；和 `-prefix` 一起给时报 `-backup-dir cannot be combined with -prefix`；没有配 `backup_output_dir` 时报用法错误（退出码 2）。现有的两条用法检查只管单桶的 `-backup-file`、`-resume-backup`：「要有备份桶」那条不适用于 `-backup-dir`（备份桶是按桶查的，缺了记 `not_backed_up`），「要有 `backup_output_dir`」那条对 `-backup-dir` 同样成立。`main` 在现有分发之前加一段：`*backupDir != ""` 时调用 `startBackupBatch(cfg, *bucket, *backupDir, *cfgPath, os.Stdout, os.Stderr)`，出错打印后退出码 1。

- [ ] **Step 1: 写失败的测试**（`command_line_test.go`，加一个写配置的辅助函数 `writeBackupDirConfig(t, path, endpoint, outDir string, withOutputDir bool)`：两个桶 ab、cd 在同一个账户下，`backup_buckets: {ab: ab_backup, cd: cd_backup}`，`output_dir_timestamp: false`）

  | 测试 | 断言 |
  |---|---|
  | `TestCommandLineAcceptsBackupDirWithoutBkt` | 用 `startRun` 造一个扫描运行的目录。`-c cfg -backup-dir <扫描目录>`，端点是 `127.0.0.1:1`：退出码 1，输出里有 `=== backup accounts ===`、`run=new dir=`、`preflight: endpoint ` |
  | `TestCommandLineRefusesBackupDirNextToAnotherInput` | 表：`-backup-dir X -backup-file Y`、`-backup-dir X -resume-dir Y`、`-backup-dir X -prefix p`。退出码 2，输出里没有 `=== backup accounts ===` |
  | `TestCommandLineNeedsBackupOutputDirForBackupDir` | 配置里没有 `backup_output_dir`：退出码 2，输出里有 `backup_output_dir` |
  | `TestCommandLineNamesTheBucketWithoutABackupBucket` | 这个测试自己写配置：账户下有 ab、cd、ef 三个桶，映射里只有 ab、cd。`-bkt ef -backup-file <path>`：退出码 2，输出里有 `ef` 和 `backup_buckets` |
  | `TestCommandLineUsageListsTheModesInOrder`（改） | 顺序表里 `"-backup-file <path>"` 之后加上 `"-backup-dir <dir>"` |
  | `TestCommandLineNamesTheRetryAndResumeFlags`（改） | 互斥的那句话现在列 8 个参数，断言的字符串改成 `-list-file / -check-file / -backup-file / -backup-dir / -resume-list / -resume-dir / -resume-check / -resume-backup are mutually exclusive` |

- [ ] **Step 2: 跑测试确认失败**

  运行：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run 'TestCommandLine' .`
  预期：新测试失败（`flag provided but not defined: -backup-dir`、退出码不对）。

- [ ] **Step 3: 实现**

  用法里 `-backup-dir` 那一行排在 `-backup-file` 后面：`-c config.yaml [-bkt <bucket>] -backup-dir <dir>   (backs up the corrupted objects a scan run found in each bucket, or only -bkt)`。

- [ ] **Step 4: 跑测试确认通过**

  运行：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race ./...`
  预期：全部 PASS。

- [ ] **Step 5: 提交**

  ```bash
  git add chunked_check_tool/main.go chunked_check_tool/command_line_test.go
  git commit -m "feat: -backup-dir starts a backup run from the directory of a scan run"
  ```

### Task 6: 补完

**Files:**
- Modify: `batch_backup.go`
- Modify: `main.go`（`-resume-dir` 的分发）
- Test: `batch_backup_test.go`、`command_line_test.go`

**Interfaces:**
- Consumes: Task 3–5 的全部。
- Produces: `func startRetryRound(bucketDir string) error`。`backup_failed.txt` 没有行时什么都不做；有行时用 `putRunList` 把它的行写成新的 `backup_list.txt`（丢掉没写完的最后一行，记进桶的 `run.log`），然后删掉 `backup_failed.txt`。
- Produces: `func finishBackupBucketInRun(cfg *Config, bucket, dir, cfgPath string, note func(string, ...any), stdout, stderr io.Writer) (bucketResult, error)`。按顺序判断：行号小于清单的行数 → 先 `note("bucket=%s backup: go on from row %d", bucket, 行号+1)`，再 `backUpBucket`（续跑）；行号不小于行数而失败文件有行 → 先 `note("bucket=%s backup: new round from backup_failed.txt", bucket)`，再 `startRetryRound`、`backUpBucket`；其余 → `skipped`，不写这种行。没有清单在这里不处理（`finishBackupBatch` 已经检查过），遇到就返回错误。传给 `backUpBucket` 的配置是 `cfg.forBucket(bucket)`，`BackupOutputDir` 是桶目录。`readBackupState` 出错时原样返回，整次运行停下。映射的检查在 `finishBackupBucketInRun` 里做，排在说明行和重试一轮之前（设计文档第 9 节：没有备份桶的桶记 `not_backed_up`，它的文件不动）；`backUpBucket` 里也保留一份，新的运行要用。
- Produces: `func finishBackupBatch(cfg *Config, onlyBucket, resumeDir, cfgPath string, stdout, stderr io.Writer) error`。依次：`isBackupRunDir(resumeDir)` 不成立就报 `-resume-dir %s: not the output directory of a backup run`；`cfg.buckets(onlyBucket)`；这些桶的目录里都必须有 `backup_list.txt`，缺的话返回 `-resume-dir %s: bucket %s has no backup_list.txt (the run was stopped before every list was built, and nothing was backed up; or it was started with -bkt); start again with -backup-dir <扫描目录>`，扫描目录取自 `scanDirOf(resumeDir)`，没有 `scan_dir.txt` 时 `-backup-dir` 后面不带目录；`checkBackupBuckets`；然后 `runBackupBatch(cfg, buckets, resumeDir, scanDirOf(resumeDir), resume=true, …)`。前面任何一步出错都不处理任何桶、不动任何文件。补完不读扫描目录。
- Modify: `runBackupBatch` 的 `resume` 为真时不合并清单，桶一律交给 `finishBackupBucketInRun`，把 `note` 传给它。
- Modify: `main` 的分发。`-resume-dir` 非空时先看 `isBackupRunDir`：是就 `finishBackupBatch`，否则照旧 `runScanBatch`。`-resume-dir` 的参数说明和用法里那一行也改成「补完一次扫描运行或备份运行」。
- 从前面任务的审查带过来的四条小改动（都是本任务要改的文件）：
  - `startBackupBatch` 在建任何目录之前拒绝「备份运行的目录就是扫描运行的目录」：`cfg.BackupOutputDir` 和 `-backup-dir` 给的目录是同一个时报错，不写任何文件。否则 `output_dir_timestamp: false` 时清理旧结果会删掉扫描自己的 `list_checkpoint.txt`、`check_failed.txt` 这些文件。
  - `TestBackupBatchBuildsEveryListBeforeItBacksUpTheFirstBucket` 里等被扣住的 GET 的 channel 改成带超时的等待（测试里等 channel 的地方一律带超时）。
  - `runBackupBatch`、`startBackupBatch` 里解释顺序的行内注释压缩到每个函数一两句；这些顺序的理由写进文档（Task 8）。
  - `main.go` 里 `-bkt` 参数的说明改成只有六个单桶参数需要它（`-prefix`、`-resume-dir`、`-backup-dir` 不需要）。

- [ ] **Step 1: 写失败的测试**（`batch_backup_test.go`）

  辅助函数：

  ```go
  // startBackupRun makes dir the directory of a backup run whose lists came
  // from scanDir. No scan directory is created: finishing never reads it.
  func startBackupRun(t *testing.T, dir, scanDir string)
  // backupDone makes the bucket's directory in dir hold a finished backup of
  // the given rows: the list, backup_ok.txt and a checkpoint at the last row.
  func backupDone(t *testing.T, dir, bucket string, rows string)
  // finishBackupRun finishes the backup run in dir and returns its error.
  func finishBackupRun(t *testing.T, cfg *Config, dir string) error
  ```

  这些测试都只手工摆出备份运行的目录，磁盘上没有扫描目录，所以每一条都同时在验证「补完不读扫描目录」。对象同 Task 4。没提到的桶都用 `backupDone` 摆成做完的样子（cd、ef 用空清单）。

  | 测试 | 断言 |
  |---|---|
  | `TestResumeBackupSkipsABucketThatIsFinished` | ab 做完（3 行）。三个桶都是 `skipped`，没有任何请求，`run.log` 里没有 `bucket=ab backup:` 开头的说明行 |
  | `TestResumeBackupContinuesABucketFromItsCheckpoint` | ab：清单 3 行、`backup_ok.txt` 是 k1、行号是 `1`（k1 的对象事先放进假 S3 的 `ab_backup`）。补完后清单是 k2、k3 两行，行号是 `2`，`backup_ok.txt` 是 3 行，`ab_backup` 里有 3 个对象；`downloads["ab/k1"] == 0`、`downloads["ab/k2"] == 1`；`bucket=ab backup: go on from row 2` 在 `bucket=ab backup ok read=2 backup_ok=2 backup_failed=0 …` 之前；返回 nil |
  | `TestResumeBackupNeedsNoScanDirectory` | 先用 `startBackupBatch` 跑成一次（三个桶都 `scanDone`），然后删掉整个扫描目录，再把 ab 变回「做到一半」：删掉 `ab/backup_checkpoint.txt`，`ab/backup_ok.txt` 里只留 k1。补完成功，`downloads["ab/k1"] == 2`，ab 的 3 个对象在 `ab_backup` 里；`run.log` 里有一行 `bucket=ab backup: go on from row 1` |
  | `TestResumeBackupRetriesTheFailedRowsOnceAndLeavesNewFailures` | ab：清单 3 行、`backup_ok.txt` 是 k1、`backup_failed.txt` 是 k2、k3 两行、行号是 `3`；`missing["ab/k3"]`。第一次补完：清单是 k2、k3 两行，`backup_failed.txt` 只有 k3，`backup_ok.txt` 是 k1、k2，行号是 `2`，`run.log` 里有一行 `bucket=ab backup: new round from backup_failed.txt`，`bucket=ab backup failed read=2 backup_ok=1 backup_failed=1 …`，返回 `1 of 3 buckets are not ok; …`。第二次补完：清单只有 k3，`downloads["ab/k2"]` 仍是 1 |
  | `TestResumeBackupDropsATornRowOfTheFailuresFile` | `backup_failed.txt` 是 k2 一整行加 `ab\x1fha`：补完后清单只有 k2 那一行；ab 的 `run.log` 里有一行含 `torn row` 和 `the retry`，没有含 `the recheck` 的行 |
  | `TestResumeBackupRetryRoundLeavesNoOldCheckpoint` | 补完前行号是 `3`，失败文件 1 行（k2，这次成功）：补完后行号是 `1` |
  | `TestResumeBackupTreatsAnEmptyFailuresFileAsNoFailure` | 清单 3 行、行号 `3`、`backup_failed.txt` 是空文件：`skipped`，没有请求 |
  | `TestResumeBackupSkipsABucketWithAnEmptyList` | `backup_list.txt` 是空文件，没有行号文件：`skipped`，没有请求 |
  | `TestResumeBackupDoesNotRepeatTheScanNotes` | 先用 `startBackupBatch` 跑一次（ab 不 `scanDone`，运行成功），数出 `run.log` 里含 `scan not finished` 的行。再补完一次：三个桶都是 `skipped`，这种行没有增加，末行 `buckets=3 ok=3 not_ok=0 scan_unfinished=0`，返回 nil |
  | `TestResumeBackupThreeTimesInARow` | ab 摆成做到一半（行号 `1`），连续补完三次：第一次做完，后两次都是 `skipped`，k1 一次也没有被下载（行号已经过了它） |
  | `TestResumeBackupOnlyBucket` | 只补 ef：`run.log` 里没有 `bucket=ab`，ab 没有请求 |
  | `TestResumeBackupReportsABucketWithoutABackupBucketAndTouchesNothing` | ab 做到一半（行号 `1`），映射里删掉 ab：`bucket=ab not_backed_up err=backup_buckets has no backup bucket for bucket ab, which has 3 rows to back up`；ab 的清单和行号文件原样，没有请求；返回 `1 of 3 buckets are not ok; …` |
  | `TestResumeBackupRefusesARunWhoseListsAreNotAllBuilt` | ab 都摆成做到一半（行号 `1`）。表：(a) 没有 `ef/` 目录；(b) 有 `ef/` 但没有 `backup_list.txt`；(c) 只有 `ab/` 有清单（当初带 `-bkt ab` 开始的样子）；(d) 同 (a)，并且没有 `scan_dir.txt`。四种都返回错误，错误里有缺清单的桶名、`has no backup_list.txt`、`start again with -backup-dir`；(d) 的 `-backup-dir` 后面没有目录。ab 的行号文件仍是 `1\n`，没有任何请求，`run.log` 里没有新写出的 `bucket=ab start`。(c) 带 `-bkt ab` 补完则正常做完 |
  | `TestResumeBackupReportsABucketWhoseRetryNeedsABackupBucketAndTouchesNothing` | ab：清单、指向最后一行的行号、`backup_failed.txt` 里有 1 行；映射里没有 ab。结果行是 `bucket=ab not_backed_up err=…`；清单和失败文件逐字节不变；`run.log` 里没有 `bucket=ab backup:` 开头的行；没有请求 |
  | `TestResumeBackupStopsWhenTheCheckpointIsNotARow` | ab 的 `backup_checkpoint.txt` 内容是 `x`：返回错误；`run.log` 有 `bucket=ab stopped err=`，没有汇总，ab 没有请求 |
  | `TestResumeBackupStartsABucketWhoseBackupHadNotBegun` | ab 只有 3 行的清单，没有别的（清单合并好了，还没轮到它备份就被杀）：3 个对象都在 `ab_backup` 里，行号是 `3` |
  | `TestBackupBatchRefusesABackupDirectoryThatIsTheScanDirectory` | `cfg.BackupOutputDir` 就是扫描目录（直接构造的配置，不带时间戳）。返回错误；扫描目录里每个桶目录根下的 `.txt`（例如空的 `list_checkpoint.txt`）原样还在，假 S3 没有收到请求，扫描目录的 `run.log` 里没有 `=== backup accounts ===` |
  | `TestResumeBackupFinishesARetryRoundInterruptedBeforeTheFailuresFileWasRemoved` | ab：清单是 k2、k3 两行（新一轮写好了），`backup_failed.txt` 也是这两行（还没来得及删），没有行号文件；`missing["ab/k3"]`。第一次补完：k2 在 `ab_backup` 里，k3 仍在 `backup_failed.txt` 里，返回错误。第二次补完：`downloads["ab/k2"] == 2`，k2 仍在备份桶里 |

  `command_line_test.go` 加 `TestCommandLineResumeDirFinishesABackupRun`：用 `startBackupRun` 造一个备份运行的目录，ab、cd 各有一份空清单，ef 有一行的清单（清单都是空的运行不发请求，退出码是 0），端点 `127.0.0.1:1`。`-c cfg -resume-dir <目录>`：退出码 1，输出里有 `=== backup accounts ===` 和 `run=resume dir=`。

- [ ] **Step 2: 跑测试确认失败**

  运行：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run 'TestResumeBackup|TestCommandLineResumeDir' .`
  预期：编译不过（`finishBackupBatch` 等未定义）。

- [ ] **Step 3: 实现**

  按 Interfaces 写。`startRetryRound` 的顺序固定：`putRunList` 成功之后才 `os.Remove` 失败文件。

- [ ] **Step 4: 跑测试确认通过**

  运行：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race ./...`
  预期：全部 PASS。

- [ ] **Step 5: 提交**

  ```bash
  git add chunked_check_tool/batch_backup.go chunked_check_tool/batch_backup_test.go chunked_check_tool/main.go chunked_check_tool/command_line_test.go
  git commit -m "feat: -resume-dir finishes every bucket of a backup run"
  ```

### Task 7: 真实进程测试

**Files:**
- Test: `batch_backup_kill_test.go`（新，`//go:build unix`）

**Interfaces:**
- Consumes: `journal_kill_test.go` 的 `startKillRound`、`waitUntil`、`waitExit`，`batch_kill_test.go` 的 `killNow`、`batchBody`，`batch_test.go` 的 `put`、`row`、`readFile`、`startRun`，`batch_backup.go` 的常量。
- Produces（只给测试用）: `batchBackupKillS3`，两个源桶 ab、cd 各 10 个对象 `k01`…`k10`，备份桶 `ab_backup`、`cd_backup`；`hold(bucket, key)` 让这个对象的 GET 等到 `endHold()`；`isHolding()`；`backups()` 返回每个备份桶里的对象和内容；`downloads()` 返回每个对象被 GET 的次数。写配置的 `writeBatchBackupKillConfig(t, path, endpoint, dir string)`：ab、cd 在同一个账户下，`output_dir_timestamp: false`，`backup_output_dir` 是 dir，`backup_buckets: {ab: ab_backup, cd: cd_backup}`，`check_concurrency: 2`，`backup_checkpoint_interval_sec: 1`，`progress_interval_sec: 1000000`。

- [ ] **Step 1: 写 `TestBatchBackupRunSurvivesKillAndResumesToEnd`**

  `testing.Short()` 时跳过。扫描目录用 `startRun` 造，ab、cd 各有 10 行损坏对象（都在 `_unknown/` 下，不带 `scanDone`）。三次执行：

  1. `-c cfg -backup-dir <扫描目录>`，扣住 `ab/k05`。等假 S3 开始扣住、并且 `<dir>/ab/run.log` 里出现一行 `backup: checkpoint ` 且它的 `row N` 的 N 不小于 1，然后 `killNow`。断言：进程死于 `SIGKILL`；`<dir>/ab/backup_list.txt` 和 `<dir>/cd/backup_list.txt` 都是完整的 10 行（清单在备份开始之前就全部合并好了）；`scan_dir.txt` 的内容是扫描目录。
  2. 扣住 `cd/k05`，`-c cfg -resume-dir <dir>`，等到 `<dir>/cd/run.log` 里有 `row N`（N 不小于 1）再杀。断言：ab 做完了，`<dir>/ab/backup_checkpoint.txt` 的行号等于 `<dir>/ab/backup_list.txt` 的行数；ab 的 k01 一共只被下载 1 次（被杀时的行号不小于 1，行号之前的行不重做）。
  3. 不扣，`-c cfg -resume-dir <dir>`，`waitExit`。断言：退出码 0；这一次输出的汇总里有 `bucket=ab skipped` 和 `bucket=cd backup ok read=6 …`（cd 在第二轮被杀时做到一半，这一轮做完，和设计文档第 15 节写的「第一个桶 `skipped`，第二个桶做完」相同），末行 `buckets=2 ok=2 not_ok=0 scan_unfinished=0`；两个备份桶里各有 10 个对象，内容和源对象相同；`<dir>` 下没有 `.tmp` 文件。

- [ ] **Step 2: 跑这个测试**

  运行：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run 'TestBatchBackupRunSurvivesKillAndResumesToEnd' -v .`
  预期：PASS。

- [ ] **Step 3: 跑全量测试**

  运行：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race ./...`
  预期：全部 PASS。

- [ ] **Step 4: 提交**

  ```bash
  git add chunked_check_tool/batch_backup_kill_test.go
  git commit -m "test: a backup run over several buckets survives kills as a real process"
  ```

### Task 8: 文档

**Files:**
- Modify: `README.md`（「运行命令」、「命令参数」、「配置」、`backup-file` 模式里说 `backup_bucket` 的地方、「失败分类与补跑链路」表里 `backup_failed.txt` 的一行；新增「多个桶的备份与补完」一节，放在「多个桶的扫描与补完」之后）
- Modify: `AGENTS.md`（§1.2 加一段；§3 加 `batch_backup.go` 一行；新增不变量 32「多账户逐桶备份与补完」，回归钉列本计划的新测试；§5 的 CLI 和配置表；§6 备份运行目录里的 `scan_dir.txt` 和 `<桶名>/`；§7.6 之后加「多个桶的备份运行」的操作步骤）
- Modify: `config.yaml`（`backup_bucket` 换成带注释的 `backup_buckets`；开头的用法加 `-backup-dir` 和指向备份运行目录的 `-resume-dir`）
- Modify: `requirement.md`

- [ ] **Step 1: 改文档**

  内容按设计文档。写明：`-backup-dir` 的用法和目录的样子；新的运行分两步（先合并每个桶的清单，全部合并完才备份第一个桶，`run.log` 里第一行 `bucket=X start` 之后这次运行不再读扫描目录）；补完只看备份目录、不读扫描目录，有桶没有清单时重新开始；`scan_dir.txt` 只记输入在哪里；一个桶做完的两个条件；补完对每个桶的三种处理；`run.log` 的各种行和末行，包括补完时做之前先说明的 `bucket=X backup: go on from row N` 和 `bucket=X backup: new round from backup_failed.txt`；合并清单时读到扫描没做完的桶怎么办；重试一轮里先写清单再删失败文件的理由；`backup_buckets` 的三个检查；使用时注意的那几条（设计文档第 13 节）。

- [ ] **Step 2: 跑全量测试**

  运行：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race ./...`
  预期：全部 PASS（`config.yaml` 的模板要能被 `LoadConfig` 读出来）。

- [ ] **Step 3: 提交**

  ```bash
  git add chunked_check_tool/README.md chunked_check_tool/AGENTS.md chunked_check_tool/config.yaml chunked_check_tool/requirement.md
  git commit -m "docs: a backup run over the buckets of a scan run"
  ```
