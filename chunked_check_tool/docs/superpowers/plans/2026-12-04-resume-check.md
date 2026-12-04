# `-resume-check` 实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** give the `-check-file` mode a row-number checkpoint and a `-resume-check <结果目录>` flag that goes on from a killed run, and make the scan's checkpoint names match (`list_checkpoint.txt`, `list_checkpoint_interval_sec`, `-resume-list <目录>`).

**Architecture:** the backup mode already keeps a list and a row checkpoint in its result directory. Its code (`rowTracker`, the checkpoint loop, the three list-replacing functions) is made mode-neutral by passing it the two file names and the log prefix; check-file then uses it from a new `runCheckFile`, which `-check-file` and `-resume-check` both go through, the way `runBackup` serves `-backup-file` and `-resume-backup`.

**Tech Stack:** Go 1.27, the repo's test fakes (`fakeBackupS3Server`, `fakeListS3`, the helper-process helpers of the two kill tests).

**Spec:** `docs/superpowers/specs/2026-12-03-resume-check-design.md`

## Global Constraints

- 设计第 1 节的名字表是唯一的出处：扫描用 `list_checkpoint.txt` / `list_checkpoint_interval_sec`（默认 3600），check-file 用 `check_list.txt` / `check_checkpoint.txt` / `check_checkpoint_interval_sec`（默认 60），备份不变。
- 三个续跑参数都指定上一轮运行的结果目录：`-resume-list <目录>`、`-resume-check <目录>`、`-resume-backup <目录>`。
- 行号 N 的含义、写 checkpoint 的三步顺序（取行号 → `FlushAndSync` → 写文件）、共用目录时换清单的顺序（写 `.tmp` → 删旧 checkpoint → 目录 fsync → 改名），都和备份的相同（`AGENTS.md` 不变量 29）。
- 每写成功一次 checkpoint，run.log 记一行 `<who>: checkpoint <路径>: row N`；写失败记 `<who>: checkpoint not written: …`。`who` 是 `check` 或 `backup`。
- 不加任何旧名字、旧格式的兼容或检测代码（根 `AGENTS.md` §4）。
- 每条实现都先写失败的测试；`go vet`、`go test -race -count=1 ./...` 通过后提交；直接提交在 `main`，不 push。
- Go 在 `/Users/gengyuanzhe/sdk/go1.27.1/bin/go`。不要跑不带参数的 `go fmt`。

## Review Focus

1. `-resume-check` 指向的目录里 `check_checkpoint.txt` 是空文件或不是行号（整机断电后可能这样）：报错退出，不处理任何对象，目录里的文件不动。→ Task 8 的 `TestRunCheckFileResumeRefusesACheckpointThatIsNotARow`。
2. `-resume-check` 指向的目录里 checkpoint 的行号比清单的行数大：同上。→ Task 8 的 `TestRunCheckFileResumeRefusesACheckpointPastTheList`。
3. `-check-file` 的输入打不开：运行失败，结果目录里不留 `check_list.txt`，免得以后被当成一轮可以续跑的运行。→ Task 7 的 `TestRunCheckFileUnreadableInputFailsTheRun` 增加一条断言。
4. 扫描和 check-file 先后写进同一个不带时间戳的 `output_dir`：两边的 checkpoint 文件都还在，内容是各自的。→ Task 8 的 `TestScanAndCheckFileShareAnOutputDirectory`。
5. `-check-file` 和 `-resume-check` 一起给：报用法错误、退出码 2，不开始运行。→ Task 8 的命令行测试。

---

### Task 1: 设计和计划入库

**Files:**
- Modify: `docs/superpowers/specs/2026-12-03-resume-check-design.md`（状态改成已批准）
- Create: `docs/superpowers/plans/2026-12-04-resume-check.md`

- [ ] **Step 1: 把设计文档的状态行改成「已批准（用户 2026-12-04：「开始处理」）」**
- [ ] **Step 2: Commit** `docs(design): a checkpoint and -resume-check for the check-file mode; scan names take list_`

### Task 2: 扫描的间隔配置项改名 `list_checkpoint_interval_sec`

**Files:**
- Modify: `config.go`（字段、默认值常量、报错文字）、`main.go`（配置快照里的那一行、`journalInterval`）、`journal.go`、`journal_test.go`（注释）、`journal_kill_test.go`（`writeKillConfig`）、`config_test.go`
- Modify: `AGENTS.md`、`README.md`、`config.yaml`

**Interfaces:**
- Produces: `Config.ListCheckpointIntervalSec int64`（yaml `list_checkpoint_interval_sec`），`defaultListCheckpointIntervalSec = 3600`。

- [ ] **Step 1: 把测试改成新名字并补上断言**

  `config_test.go`：`TestLoadConfig_ListCheckpointIntervalSec`（不配 3600；`list_checkpoint_interval_sec: 30` 得 30；`-1` 报错且错误里有 `list_checkpoint_interval_sec`），`TestPrintConfigNamesTheListCheckpointInterval`（快照含 `\n    list_checkpoint_interval_sec: 3600\n`）。`journal_kill_test.go` 的 `writeKillConfig` 用新键。

- [ ] **Step 2: 运行，确认失败**

  Run: `go test -count=1 -run 'TestLoadConfig_ListCheckpointIntervalSec|TestPrintConfigNamesTheListCheckpointInterval' .`
  Expected: FAIL（新键还不认识）

- [ ] **Step 3: 改 `config.go`、`main.go` 和两处注释**（字段、常量、yaml 标签、报错、快照那一行）
- [ ] **Step 4: 全量测试通过；`AGENTS.md`、`README.md`、`config.yaml` 里这个键换成新名字**（`AGENTS.md` §7.5 那段 2026-11-28 的实跑记录不动）
- [ ] **Step 5: Commit** `refactor(config): the scan's snapshot interval is list_checkpoint_interval_sec`

### Task 3: 扫描的快照文件改名 `list_checkpoint.txt`

**Files:**
- Modify: `journal.go`（新增常量）、`main.go`（`journalPath`）、`journal_checkpoint_test.go`、`journal_kill_test.go`、`main_journal_test.go`、`journal_test.go`、`journal_resume_test.go`、`command_line_test.go`
- Modify: `AGENTS.md`、`README.md`、`config.yaml`

**Interfaces:**
- Produces: `const listCheckpointName = "list_checkpoint.txt"`（`journal.go`）。

- [ ] **Step 1: 测试里的文件名全部换成 `list_checkpoint.txt`**（命令行测试里 `-resume-list` 那一行改成核对 `resume_list: <目录>`，目录先随意，Task 4 定）
- [ ] **Step 2: 运行这些测试，确认因为找不到新文件而失败**

  Run: `go test -count=1 -run 'Journal|Checkpoint' .`
  Expected: FAIL

- [ ] **Step 3: `journal.go` 加常量，`main.go` 的 `journalPath` 用它**
- [ ] **Step 4: 全量测试通过；三份文档里的文件名换掉**（`AGENTS.md` 实跑记录里本来就写 `journal.txt` 的行不动）
- [ ] **Step 5: Commit** `refactor(journal): the scan's snapshot is list_checkpoint.txt`

### Task 4: `-resume-list` 指定结果目录

**Files:**
- Modify: `main.go`（参数说明、`run()` 里读快照的那一行）、`main_journal_test.go`、`journal_resume_test.go`、`journal_test.go`、`journal_kill_test.go`、`command_line_test.go`
- Modify: `AGENTS.md`、`README.md`

**Interfaces:**
- Consumes: `listCheckpointName`（Task 3）、`seedFromJournal(path string, l *Lister) (seeded bool, err error)`。
- Produces: `run()` 的 `resumeList` 参数是目录；快照路径是 `filepath.Join(resumeList, listCheckpointName)`。

- [ ] **Step 1: 改测试**

  `journal_resume_test.go` 的 `writeJournal(t, content)` 改成把内容写进 `<临时目录>/list_checkpoint.txt` 并返回目录。`main_journal_test.go`：`TestRunResumeJournalBadFileScansNothingAndKeepsTheFile` 把坏文件写成 `<dir>/list_checkpoint.txt`、传目录；`TestRunResumeListRefusesAListFailedFile` 换成 `TestRunResumeListRefusesAFilePath`——把一个文件的路径传给 `-resume-list`（旧习惯是指定文件），断言：返回错误、0 次 LIST、那个文件内容不变、`<dir>/list_checkpoint.txt` 没有被写出。`journal_kill_test.go` 续跑时传 `outDir`。`command_line_test.go`：`-resume-list` 带目录能走到预检，快照含 `\n    resume_list: <目录>\n`。

- [ ] **Step 2: 运行，确认失败**

  Run: `go test -count=1 -run 'TestRunResume|TestCommandLine|TestJournalScanSurvivesKill' .`
  Expected: FAIL

- [ ] **Step 3: `run()` 拼出快照路径；参数说明改成「上一轮扫描运行的结果目录，读其中的 `list_checkpoint.txt`」**
- [ ] **Step 4: 全量测试通过；两份文档里 `-resume-list <…>/check_checkpoint.txt` 的写法改成 `-resume-list <目录>`**
- [ ] **Step 5: Commit** `feat: -resume-list takes the result directory of the killed scan`

### Task 5: 备份的清单和 checkpoint 代码改成两种模式共用

**Files:**
- Modify: `backup_list.go`、`backup_checkpoint.go`、`main.go`（`runBackup` 的调用处）
- Test: `backup_list_test.go`、`backup_checkpoint_test.go`、`backup_resume_kill_test.go`、`main_backup_test.go`（改成新名字，断言不变）

**Interfaces:**
- Produces（都在 `backup_list.go`，除了最后两个）:
  - `type runFiles struct { who, list, checkpoint string }`
  - `var backupRunFiles = runFiles{"backup", backupListName, backupCheckpointName}`
  - `var checkRunFiles = runFiles{"check", "check_list.txt", "check_checkpoint.txt"}`
  - `func putRunList(dir string, files runFiles, write func(w *bufio.Writer) error) error`
  - `func copyRunList(src, dir string, files runFiles) error`
  - `func writeResumeList(prev, dir string, files runFiles) (listRows, checkpoint, remaining int64, err error)`
  - `func readCheckpoint(dir string, files runFiles) (int64, error)`
  - `var listDirSync = fsyncDir`（原 `backupDirSync`）
- Produces（`backup_checkpoint.go`）: `type rowCheckpoints`（原 `backupCheckpoints`，多一个 `who` 字段），`func newCheckpoints(path string, interval time.Duration, rows *rowTracker, out resultFlusher, who string) *rowCheckpoints`。两行日志以 `who` 开头。

- [ ] **Step 1: 把测试里的调用改成新名字和新参数**（备份的断言一条不变）
- [ ] **Step 2: 改两个源文件和 `runBackup` 的调用处**；目录 fsync 失败的日志改成 `%s: fsync %s: %v`，第一个 `%s` 是 `files.who`
- [ ] **Step 3: 验证**

  Run: `go vet ./... && go test -race -count=1 ./...`
  Expected: 全部通过

- [ ] **Step 4: Commit** `refactor: the list and checkpoint code serves every run that works through a list`

### Task 6: check-file 的间隔配置项 `check_checkpoint_interval_sec`

**Files:**
- Modify: `config.go`、`main.go`（快照里的那一行，紧跟 `list_checkpoint_interval_sec`）、`config_test.go`

**Interfaces:**
- Produces: `Config.CheckCheckpointIntervalSec int64`（yaml `check_checkpoint_interval_sec`），`defaultCheckCheckpointIntervalSec = 60`；`func checkCheckpointInterval(cfg *Config) time.Duration`（`backup_checkpoint.go`，0 取默认）。

- [ ] **Step 1: 测试**：`TestLoadConfig_CheckCheckpointIntervalSec`（不配 60；`5` 得 5；`-1` 报错且错误里有 `check_checkpoint_interval_sec`），`TestPrintConfigNamesTheCheckCheckpointInterval`（快照含 `\n    check_checkpoint_interval_sec: 60\n`）
- [ ] **Step 2: 运行，确认失败**
- [ ] **Step 3: 实现**
- [ ] **Step 4: 运行，确认通过**
- [ ] **Step 5: Commit** `feat(config): check_checkpoint_interval_sec for the check-file mode`

### Task 7: `-check-file` 留下清单并写 checkpoint（`runCheckFile`）

**Files:**
- Modify: `main.go`（新函数 `runCheckFile`；`run()` 开头把 `-check-file` 转给它，删掉自己的文件输入分支和 `fileInput`）
- Create: `check_file_run.go`（`checkJob`、`parseCheckJob`）
- Test: `main_test.go`、`main_journal_test.go`、`progress_test.go`（现有调用 `run()` 的 check-file 测试不改调用方式）

**Interfaces:**
- Produces: `func runCheckFile(cfg *Config, bucket, checkFile, resumeCheck string, stdout io.Writer) error`；`type checkJob struct { task VerifyTask; row int64 }`；`func parseCheckJob(line, bucket string, lineNum int) (checkJob, error)`。`run()` 的签名不变。
- Consumes: `checkRunFiles`、`newCheckpoints`、`copyRunList`（Task 5），`checkCheckpointInterval`（Task 6），`runWorker[T]`，`fileSource[T].onMalformed`。

- [ ] **Step 1: 写失败的测试**

  `main_test.go`：
  - `TestRunCheckFileKeepsItsListAndCheckpoint`：输入 3 行干净的普通对象；运行后 `<dir>/check_list.txt` 和输入逐字节相同，`<dir>/check_checkpoint.txt` 是 `3\n`；run.log 的输出里有 `check: checkpoint <dir>/check_checkpoint.txt: row 3`。
  - `TestRunCheckFileAMalformedRowIsHandled`：输入是一行坏行加两行好行；`check_checkpoint.txt` 是 `3\n`，`parse_failed: 1`。
  - `TestRunCheckFileUnreadableInputFailsTheRun` 加一条断言：`<dir>/check_list.txt` 不存在。

- [ ] **Step 2: 运行，确认失败**

  Run: `go test -count=1 -run 'TestRunCheckFile' .`
  Expected: FAIL（没有清单和 checkpoint 文件）

- [ ] **Step 3: 实现 `runCheckFile`**。顺序照 `runBackup`：预检 → `NewOutput(cfg, bucket, FileInputCheckFile)` → 复制清单（失败则 `out.Close()` 后返回错误，不碰任何对象）→ 进度行 → 行号记录器 → worker（`runWorker(jobCh, func(job checkJob) (nodeVerdict, error) { verdict, err := c.Handle(job.task); rows.handled(job.row); return verdict, err }, checkBusy, i, slow)`）→ `checkpoints.Start()` → 读清单 → 等待 → `checkpoints.Stop()` → `progress.Stop()` → `out.Close()` → 汇总。`-resume-check` 这一轮先只留出分支（Task 8 填）。
- [ ] **Step 4: 验证**：check-file 的现有测试（`TestRunCheckFileEndToEnd`、进度行、`TestJournalNotCreatedForFileInput` 等）原样通过

  Run: `go vet ./... && go test -race -count=1 ./...`
  Expected: 全部通过

- [ ] **Step 5: Commit** `feat(check): a -check-file run keeps its list and writes a checkpoint`

### Task 8: `-resume-check`

**Files:**
- Modify: `main.go`（参数、校验、互斥提示、用法提示、配置快照 `resume_check:`、`runCheckFile` 的续跑分支）
- Test: `main_test.go`、`command_line_test.go`

**Interfaces:**
- Consumes: `writeResumeList(prev, dir, checkRunFiles)`（Task 5）。

- [ ] **Step 1: 写失败的测试**
  - `main_test.go`：`TestRunCheckFileResumeChecksOnlyTheRowsAfterTheCheckpoint`（上一轮目录里 6 行清单、checkpoint 是 4；本轮只对后 2 行的对象发请求，`read: 2`）；`TestRunCheckFileResumeRefusesADirectoryWithoutAList`；`TestRunCheckFileResumeRefusesACheckpointThatIsNotARow`；`TestRunCheckFileResumeRefusesACheckpointPastTheList`；`TestRunCheckFileWithAnEmptyList`（`read: 0`，checkpoint 是 `0\n`）；`TestScanAndCheckFileShareAnOutputDirectory`。
  - `command_line_test.go`：`-resume-check <目录>` 能走到预检，快照含 `\n    resume_check: <目录>\n`；`-check-file a -resume-check b` 退出码 2。
- [ ] **Step 2: 运行，确认失败**
- [ ] **Step 3: 实现**。续跑分支照 `runBackup`：先确认 `<目录>/check_list.txt` 在（不在就返回错误，这一步在打开本轮结果文件之前），`writeResumeList(resumeCheck, dir, checkRunFiles)`，成功后 `log.Printf("check: resume from %s: %d rows in its list, checkpoint after row %d, %d rows to check", …)`。互斥提示列出六个参数；`is_check` 的提示改成「`-check-file` / `-resume-check` 需要」。
- [ ] **Step 4: 验证**

  Run: `go vet ./... && go test -race -count=1 ./...`
  Expected: 全部通过

- [ ] **Step 5: Commit** `feat(check): -resume-check goes on from a killed run's checkpoint`

### Task 9: 真实进程：杀掉再续跑

**Files:**
- Create: `check_file_kill_test.go`（`//go:build unix`；复用 `backup_resume_kill_test.go` 的假 S3、`startBackupRound`、`waitUntil`）

- [ ] **Step 1: 写 `TestCheckFileRunSurvivesKillAndResumesToEnd`**：清单 60 行（`srcbucket\x1fkNN\x1f<ETag>`），第 29 行的对象不在桶里，扣住第 31 行的 GET；等 run.log 出现 `check: checkpoint <outDir>/check_checkpoint.txt: row 30` 后 `kill -9`；核对被杀那一轮：checkpoint 是 `30\n`，第 1 到 30 行里除第 29 行外都在 `ok_objects.txt`，第 29 行在 `check_failed.txt`；用 `-resume-check <outDir>` 续跑到同一个目录：`read: 30`、`ok_obj: 30`；两轮的 `ok_objects.txt` 合起来是除第 29 行外的 59 个对象；假 S3 收到的第 30 行及之前的对象的 GET 次数和备份那个测试的规则相同（不重复）。
- [ ] **Step 2: 运行，确认通过**（它钉的是 Task 7、8 已经做好的行为；再做一次故意改坏——续跑无视 checkpoint——确认它会失败）

  Run: `go test -count=1 -run TestCheckFileRunSurvivesKillAndResumesToEnd -v .`
  Expected: PASS
- [ ] **Step 3: Commit** `test(check): a killed check-file run resumes from its checkpoint and loses no row`

### Task 10: 文档

**Files:**
- Modify: `AGENTS.md`（新不变量 30；模块表加 `check_file_run.go`、改 `backup_list.go` / `backup_checkpoint.go` 两行；配置表、文件表、§5 参数、§7.4 改写、新增 §7.7）、`README.md`（参数表、配置表、新的一节「check-file 被中断后的续跑」）、`config.yaml`

- [ ] **Step 1: 按设计第 8、11 节改三份文档**
- [ ] **Step 2: Commit** `docs(check): the checkpoint of a -check-file run and -resume-check`
