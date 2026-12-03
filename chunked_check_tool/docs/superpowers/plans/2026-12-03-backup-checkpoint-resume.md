# 备份模式 checkpoint 续跑 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `-backup-file` 运行时每隔 `backup_checkpoint_interval_sec`（默认 60 秒）写一个 checkpoint，表示清单里这个行号之前的行都已处理完；新增 `-resume-backup <上一轮结果目录>`，从 checkpoint 之后的一行接着备份。

**Architecture:** 每一轮备份都把自己要处理的清单放在结果目录的 `backup_list.txt` 里：第一次备份是输入文件的副本，续跑是上一轮清单里没做完的那部分。`fileSource` 读这份清单并给每一行一个行号，worker 在一行的结果交给输出之后报告给 `rowTracker`；tracker 只在前面各行全都处理完之后才让行号前进。`backupCheckpoints` 每个间隔取这个行号，先把结果文件刷盘并 fsync，再写 `backup_checkpoint.txt`。`run()` 的签名不变：`main` 把 `-resume-backup` 直接交给 `runBackup`。

**Tech Stack:** Go 1.27，标准库 `bufio`、`os`、`sync`、`time`；测试用 `net/http/httptest`、`os/exec`。

**Spec:** `docs/superpowers/specs/2026-12-03-backup-checkpoint-resume-design.md`（已批准）。先读 spec §3.2（checkpoint 记什么）、§4（为什么不会漏）和 §3.5（共用目录时的顺序）。

## Global Constraints

- **只在隔离的检出目录里工作**：`/Users/gengyuanzhe/code/S3/golang/chunked_check_tool/.worktrees/backup-checkpoint-resume`，分支 `backup-checkpoint-resume`。不进入、不修改 `/Users/gengyuanzhe/code/S3/golang/chunked_check_tool` 下 `.worktrees/` 以外的任何文件：另一个会话正在那里实现节点绑定与慢速模式。用户 2026-12-03 要求等那一项完全做完之后再合并回 main，合并前要先问用户。
- 在分支上提交，不合并、不 push。提交信息用英文，写清为什么改、改了什么、怎么验证的。不带 `Co-authored-by` 行。
- 所有命令都指向检出目录里的包目录，用 `git -C` 和 `go -C`，不 `cd`：
  - 包目录：`/Users/gengyuanzhe/code/S3/golang/chunked_check_tool/.worktrees/backup-checkpoint-resume/chunked_check_tool`
  - 单个测试：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go -C <包目录> test -run '<Name>' -count=1 .`
  - 全量带竞态检测：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go -C <包目录> test -race -count=1 ./...`（2026-12-03 开工前的基线：通过，约 12.4 秒）
- gofmt 的基线（2026-12-03 开工前）：`checker_test.go`、`preflight_test.go`、`resume_list.go` 不干净。旧偏差不顺手修，也不新增；其余改过的 `.go` 文件 `gofmt -l` 不输出文件名。永远不跑不带参数的 `go fmt`。
- 不做兼容：不留 `scripts/backup-retry.sh`，不加任何对旧做法的提示。
- 文件格式不变：各结果文件的行逐字节不变。`run()` 的签名不变。
- 代码注释用英文，文档用平实的中文。
- 名字固定：参数 `-resume-backup`；配置项 `backup_checkpoint_interval_sec`，默认 60；文件 `backup_list.txt`、`backup_checkpoint.txt`；它们写盘时用的临时文件名是原名加 `.tmp`。
- checkpoint 的三步顺序不能变：取行号 → 结果文件刷盘并 fsync → 写 checkpoint（spec §3.3、§4）。
- 换清单和换 checkpoint 的顺序不能变：新清单写完并 fsync 之后，先删 `backup_checkpoint.txt`，再把新清单改名到位（spec §3.5）。

## Review Focus

spec 提到、但各任务的测试容易漏掉的五种情况。每一条都有对应的测试，写在拥有那段代码的任务里。

1. 输入文件最后一行没有换行符：这一行要照常备份，续跑的清单里也要有它。→ Task 3 的 `TestCopyBackupListWritesTheWholeFile`、`TestWriteResumeListKeepsTheRowsAfterTheCheckpoint`
2. `backup_checkpoint.txt` 的内容带换行符（工具自己写出来的样子）：要能读。→ Task 2 的 `TestReadBackupCheckpoint`
3. 上一轮在复制清单的中途被杀，目录里只有 `backup_list.txt.tmp`：续跑要报错，不处理任何对象。→ Task 5 的 `TestRunBackupResumeRefusesADirectoryWithoutAList`
4. 清单是空的：正常运行结束，续跑它时 `read: 0`。→ Task 5 的 `TestRunBackupWithAnEmptyList`
5. 被杀时留下半份 `backup_checkpoint.txt.tmp`：下一次写 checkpoint 直接覆盖它。→ Task 2 的 `TestWriteCheckpointReplacesALeftoverTempFile`

---

### Task 1: 行号追踪器 `rowTracker`

**Files:**
- Create: `backup_checkpoint.go`
- Create: `backup_checkpoint_test.go`

**Interfaces:**
- Produces:
  - `type rowTracker struct`（字段不对外）
  - `func newRowTracker() *rowTracker`
  - `func (t *rowTracker) handled(row int64)`：第 row 行的结果已经交给输出
  - `func (t *rowTracker) safeRow() int64`：返回 N，第 1 行到第 N 行都已处理完

- [ ] **Step 1: 写失败的测试**

```go
func TestRowTrackerAdvancesOnlyPastHandledRows(t *testing.T) {
	rows := newRowTracker()
	if got := rows.safeRow(); got != 0 {
		t.Fatalf("safe row = %d before any row is handled; want 0", got)
	}
	rows.handled(2) // finished before row 1
	rows.handled(3)
	if got := rows.safeRow(); got != 0 {
		t.Fatalf("safe row = %d with row 1 not handled; want 0", got)
	}
	rows.handled(1)
	if got := rows.safeRow(); got != 3 {
		t.Fatalf("safe row = %d once rows 1, 2 and 3 are handled; want 3", got)
	}
}
```

- [ ] **Step 2: 运行，确认因为 `newRowTracker` 未定义而失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go -C <包目录> test -run 'TestRowTracker' -count=1 .`
Expected: FAIL，`undefined: newRowTracker`

- [ ] **Step 3: 实现 `rowTracker`**

`safe` 是 N；`beyond` 是 N 之后已经处理完的行号的集合。`handled(row)`：`row == safe+1` 时 `safe` 加一，然后把 `beyond` 里紧挨着的下一个行号逐个并入；否则把 row 放进 `beyond`。两个方法都用一把互斥锁，worker 和 checkpoint 循环会同时调用。

- [ ] **Step 4: 运行，确认通过**

Run: 同 Step 2。Expected: PASS

- [ ] **Step 5: 提交**

`git -C <检出目录> add chunked_check_tool/backup_checkpoint.go chunked_check_tool/backup_checkpoint_test.go`，提交信息 `feat(backup): keep the last list row before which every row is handled`

---

### Task 2: checkpoint 文件的读写和定期写入

**Files:**
- Modify: `backup_checkpoint.go`
- Modify: `backup_checkpoint_test.go`

**Interfaces:**
- Consumes: Task 1 的 `rowTracker`
- Produces:
  - `const backupCheckpointName = "backup_checkpoint.txt"`
  - `func readBackupCheckpoint(dir string) (int64, error)`：目录里没有这个文件时返回 `(0, nil)`
  - `func writeCheckpoint(path string, row int64) error`：先写 `path+".tmp"`，再改名成 path
  - `type resultFlusher interface { FlushAndSync() error }`
  - `func newBackupCheckpoints(path string, interval time.Duration, rows *rowTracker, out resultFlusher) *backupCheckpoints`
  - `func (c *backupCheckpoints) write() error`：三步顺序（见 Global Constraints）
  - `func (c *backupCheckpoints) Start()`：每个间隔写一次，出错时用 `log.Printf` 记 `backup: checkpoint not written: %v`，继续循环
  - `func (c *backupCheckpoints) Stop()`：结束循环并写最后一个 checkpoint，写完才返回

- [ ] **Step 1: 写失败的测试**

测试替身：`flushSpy` 实现 `resultFlusher`，记下被调用时 checkpoint 文件里的行号、被调用的次数，并可以返回一个错误。

```go
func TestBackupCheckpointWriteFlushesResultsBeforeMovingTheRow(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, backupCheckpointName)
	writeCheckpoint(path, 5)
	rows := newRowTracker()
	for row := int64(1); row <= 8; row++ {
		rows.handled(row)
	}
	spy := &flushSpy{dir: dir}
	if err := newBackupCheckpoints(path, time.Second, rows, spy).write(); err != nil {
		t.Fatal(err)
	}
	if spy.flushes != 1 || spy.rowAtFlush != 5 {
		t.Fatalf("results flushed %d times with the checkpoint at row %d; want once, while it still said 5", spy.flushes, spy.rowAtFlush)
	}
	if got, err := readBackupCheckpoint(dir); err != nil || got != 8 {
		t.Fatalf("checkpoint = %d, %v after the write; want 8", got, err)
	}
}

func TestBackupCheckpointWriteKeepsTheOldRowWhenResultsCannotBeFlushed(t *testing.T) {
	// 同上的准备；spy.err = errors.New("disk full")
	// write() 返回这个错误；readBackupCheckpoint(dir) 仍是 5
}

func TestBackupCheckpointsWriteWhileRunningAndOnceAtStop(t *testing.T) {
	// interval 5 毫秒。Start 后把第 1 到 20 行逐个报告给 tracker。
	// Stop 返回后 readBackupCheckpoint(dir) 是 20。
	// 再报告第 21 行，等 30 毫秒，checkpoint 仍是 20：Stop 之后不再写。
}

func TestReadBackupCheckpoint(t *testing.T) {
	// 没有 checkpoint 文件的目录：0, nil。"12\n"：12, nil。"abc"、"-1"：返回错误。
}

func TestWriteCheckpointReplacesALeftoverTempFile(t *testing.T) {
	// 先在目录里放一个内容为半截的 backup_checkpoint.txt.tmp，再 writeCheckpoint(path, 3)。
	// readBackupCheckpoint 是 3，目录里没有 .tmp 文件。
}
```

- [ ] **Step 2: 运行，确认因为函数未定义而失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go -C <包目录> test -run 'TestBackupCheckpoint|TestBackupCheckpoints|TestReadBackupCheckpoint|TestWriteCheckpoint' -count=1 .`
Expected: FAIL，`undefined: writeCheckpoint`

- [ ] **Step 3: 实现**

`readBackupCheckpoint` 读入整个文件（它只有一个数字），去掉首尾空白后用 `strconv.ParseInt` 解析；解析不出或者结果是负数时返回带目录名和文件内容的错误。`write()` 里 `out.FlushAndSync()` 出错就直接返回错误，不写文件。checkpoint 文件本身不 fsync（spec §9）。`Stop()` 关闭 `stop` 通道，等循环 goroutine 退出，再调一次 `write()`。

- [ ] **Step 4: 运行，确认通过；再跑一次全量**

Run: 同 Step 2。Expected: PASS
Run: 全量带竞态检测（命令见 Global Constraints）。Expected: `ok chunked_check_tool`

- [ ] **Step 5: 提交**

`git -C <检出目录> add chunked_check_tool/backup_checkpoint.go chunked_check_tool/backup_checkpoint_test.go`，提交信息 `feat(backup): write a checkpoint after the result files are on disk`

---

### Task 3: 结果目录里的清单

**Files:**
- Create: `backup_list.go`
- Create: `backup_list_test.go`

**Interfaces:**
- Consumes: Task 2 的 `backupCheckpointName`、`readBackupCheckpoint`
- Produces:
  - `const backupListName = "backup_list.txt"`
  - `func copyBackupList(src, dir string) error`
  - `func writeResumeList(prev, dir string) (listRows, checkpoint, remaining int64, err error)`：把 `prev` 的清单里第 `checkpoint+1` 行起的各行写进 `dir` 的清单；返回上一轮清单的行数、checkpoint 的行号、写出的行数
  - `func putBackupList(dir string, write func(w *bufio.Writer) error) error`
  - `func copyRowsAfter(path string, first int64, w *bufio.Writer) (lines int64, err error)`

- [ ] **Step 1: 写失败的测试**

```go
func TestCopyBackupListWritesTheWholeFile(t *testing.T) {
	// src 的内容是 "r1\nr2\nr3"（最后一行没有换行符）。
	// copyBackupList(src, dir) 之后，dir/backup_list.txt 与 src 逐字节相同，目录里没有 .tmp 文件。
}

func TestCopyBackupListLeavesNoListWhenTheSourceCannotBeRead(t *testing.T) {
	// src 不存在：返回错误；目录里没有 backup_list.txt，也没有 .tmp 文件。
}

func TestPutBackupListRemovesTheCheckpointAfterTheNewListIsWritten(t *testing.T) {
	// 目录里先有 backup_checkpoint.txt，内容是 "7"。
	// putBackupList(dir, 写入两行) 之后：清单是这两行，backup_checkpoint.txt 不存在。
}

func TestPutBackupListKeepsEverythingWhenWritingFails(t *testing.T) {
	// 目录里先有 backup_list.txt（内容 "old\n"）和 backup_checkpoint.txt（"7"）。
	// write 返回错误。之后清单仍是 "old\n"，checkpoint 仍是 7。
}

func TestWriteResumeListKeepsTheRowsAfterTheCheckpoint(t *testing.T) {
	// prev 的清单是 5 行，backup_checkpoint.txt 是 "2"。
	// writeResumeList(prev, dir) 返回 (5, 2, 3, nil)；dir 的清单是第 3、4、5 行。
}

func TestWriteResumeListWithoutACheckpointStartsAtTheFirstRow(t *testing.T) {
	// prev 没有 backup_checkpoint.txt：返回 (5, 0, 5, nil)；dir 的清单和 prev 的相同。
}

func TestWriteResumeListRefusesACheckpointItCannotRead(t *testing.T) {
	// prev 的 backup_checkpoint.txt 是 "abc"：返回错误；dir 里没有清单。
}

func TestWriteResumeListInTheSameDirectoryReplacesListAndCheckpoint(t *testing.T) {
	// prev 和 dir 是同一个目录，清单 5 行，checkpoint "2"。
	// 调用之后：清单是第 3、4、5 行，backup_checkpoint.txt 不存在。
}
```

- [ ] **Step 2: 运行，确认因为函数未定义而失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go -C <包目录> test -run 'TestCopyBackupList|TestPutBackupList|TestWriteResumeList' -count=1 .`
Expected: FAIL，`undefined: copyBackupList`

- [ ] **Step 3: 实现**

`putBackupList` 的顺序：新建 `backup_list.txt.tmp` → 调用 write → Flush → Sync → Close → 删除 `backup_checkpoint.txt`（不存在就算了）→ 改名。write、Flush 或 Sync 出错时删掉 `.tmp` 并返回错误，这时候目录里的旧清单和旧 checkpoint 都没动。`copyRowsAfter` 用 `bufio.Reader` 的 `ReadString('\n')` 逐行读，行内容原样写出；最后一行没有换行符时补一个。

- [ ] **Step 4: 运行，确认通过**

Run: 同 Step 2。Expected: PASS

- [ ] **Step 5: 提交**

`git -C <检出目录> add chunked_check_tool/backup_list.go chunked_check_tool/backup_list_test.go`，提交信息 `feat(backup): keep each run's list in its result directory`

---

### Task 4: 配置项 `backup_checkpoint_interval_sec`

**Files:**
- Modify: `config.go`（`Config` 结构体、`LoadConfig`）
- Modify: `main.go`（`printConfig`）
- Modify: `config_test.go`（`printConfig` 的 4 处调用各加一个参数）
- Modify: `config.yaml`（示例配置和注释）

**Interfaces:**
- Produces:
  - `const defaultBackupCheckpointIntervalSec int64 = 60`
  - `Config.BackupCheckpointIntervalSec int64`，yaml 键 `backup_checkpoint_interval_sec`
  - `printConfig(w io.Writer, cfgPath string, cfg *Config, bucket, prefix, checkFile, backupFile, resumeBackup, resumeList, resumeJournal, runLogPath string)`，多打印两行：`resume_backup:` 和 `backup_checkpoint_interval_sec:`

- [ ] **Step 1: 写失败的测试**

```go
func TestLoadConfig_BackupCheckpointIntervalSec(t *testing.T) {
	// 不配：60。配 backup_checkpoint_interval_sec: 5：5。配 -1：报错，错误信息含 backup_checkpoint_interval_sec。
}

func TestPrintConfigNamesTheBackupCheckpointSettings(t *testing.T) {
	// printConfig(&buf, "cfg.yaml", &Config{}, "bkt", "", "", "", "/prev", "", "", "run.log")
	// 输出含 "resume_backup: /prev" 和 "backup_checkpoint_interval_sec: 0"。
}
```

- [ ] **Step 2: 运行，确认失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go -C <包目录> test -run 'TestLoadConfig_BackupCheckpointIntervalSec|TestPrintConfigNamesTheBackupCheckpointSettings' -count=1 .`
Expected: FAIL，`cfg.BackupCheckpointIntervalSec undefined`

- [ ] **Step 3: 实现**

规则和 `journal_checkpoint_interval_sec` 相同：不配或配 0 取默认值，负值报错，错误信息 `backup_checkpoint_interval_sec must be >= 1 seconds (got %d)`。`printConfig` 的 `resume_backup:` 一行放在 `backup_file:` 之后，`backup_checkpoint_interval_sec:` 一行放在 `journal_checkpoint_interval_sec:` 之后。`config.yaml` 在 `journal_checkpoint_interval_sec` 后面加上这一项，注释说明它只用于备份模式、默认 60 秒、间隔越短被杀后重复处理的越少。

- [ ] **Step 4: 运行，确认通过**

Run: 同 Step 2，再跑 `TestPrintConfig` 和 `TestLoadConfig` 开头的全部测试。Expected: PASS

- [ ] **Step 5: 提交**

`git -C <检出目录> add chunked_check_tool/config.go chunked_check_tool/main.go chunked_check_tool/config_test.go chunked_check_tool/config.yaml`，提交信息 `feat(config): add backup_checkpoint_interval_sec`

---

### Task 5: 接进备份流程，新增 `-resume-backup`，删除旧脚本

**Files:**
- Modify: `main.go`（`main` 的参数和分发、`runBackup`、`uploadBackupList`）
- Modify: `file_source.go`（加一个可选的回调）
- Modify: `backup_checkpoint.go`（`backupJob`、`parseBackupJob`）
- Modify: `main_backup_test.go`
- Delete: `scripts/backup-retry.sh`、`backup_retry_script_test.go`

**Interfaces:**
- Consumes: Task 1–4 的全部接口
- Produces:
  - `fileSource` 的新字段 `onMalformed func(row int64)`：nil 表示不回调；否则每一行坏行在写进 `parse_failed.txt` 之后，用它的行号调用一次
  - `type backupJob struct { task BackupTask; row int64 }`
  - `func parseBackupJob(line, bucket string, lineNum int) (backupJob, error)`
  - `func runBackup(cfg *Config, bucket, backupFile, resumeBackup string, stdout io.Writer) error`：两者恰好一个非空
  - `func uploadBackupList(ctx context.Context, cfg *Config, bucket, path, base string) error`：归档对象名是 `.backup_lists/<base>_<时间戳>.txt`

- [ ] **Step 1: 写失败的测试（`main_backup_test.go`）**

先给 `TestRunBackupFileEndToEnd` 加两条断言：运行之后 `cfg.OutputDir` 里的 `backup_list.txt` 和输入文件逐字节相同，`backup_checkpoint.txt` 的内容是 `5\n`（清单有 5 行，其中第 4 行是坏行）。

```go
func TestRunBackupResumeBacksUpOnlyTheRowsAfterTheCheckpoint(t *testing.T) {
	f := newFakeBackupS3Server(t)
	content := []byte("plain regular object body")
	rows := make([]string, 0, 5)
	for i := 1; i <= 5; i++ {
		key := fmt.Sprintf("k%d", i)
		f.objects[key] = fakeBackupObject{ETag: md5Hex(content), Content: content}
		rows = append(rows, "srcbucket\x1f"+key+"\x1f"+md5Hex(content))
	}
	prev := t.TempDir()
	writeFile(t, prev, backupListName, strings.Join(rows, "\n")+"\n")
	writeFile(t, prev, backupCheckpointName, "2\n")

	var buf bytes.Buffer
	if err := runBackup(cfg, "srcbucket", "", prev, &buf); err != nil {
		t.Fatal(err)
	}
	// 汇总含 "read: 3" 和 "backup_ok: 3"。
	// f.relayed 里有 k3、k4、k5，没有 k1、k2。
	// cfg.BackupOutputDir 的 backup_list.txt 是第 3、4、5 行，backup_checkpoint.txt 是 "3\n"。
}

func TestRunBackupResumeRefusesADirectoryWithoutAList(t *testing.T) {
	// 目录里只有 backup_list.txt.tmp。
	// runBackup 返回的错误含 backup_list.txt；f.relayed 为空。
}

func TestRunBackupWithAnEmptyList(t *testing.T) {
	// 输入文件是空的。第一次备份：err 为 nil，汇总含 "read: 0"，backup_checkpoint.txt 是 "0\n"。
	// 用这一轮的目录续跑：err 为 nil，汇总含 "read: 0"。
}

func TestFileSourceReportsAMalformedRowAsHandled(t *testing.T) {
	// 输入两行：第一行是坏行，第二行是合法行。onMalformed 记下被调用的行号。
	// Run 结束后记下的是 [1]。
}
```

- [ ] **Step 2: 运行，确认失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go -C <包目录> test -run 'TestRunBackup|TestFileSourceReports' -count=1 .`
Expected: FAIL，`too many arguments in call to runBackup`

- [ ] **Step 3: 实现**

`main`：
- 新参数 `resumeBackup`。五个文件参数互斥，提示信息里列出全部五个。
- `-resume-backup` 需要配置了 `backup_bucket` 和 `backup_output_dir`，否则用法提示后退出码 2。
- `-resume-backup` 的 `run.log` 也落在 `BackupOutputDir`。
- `run()` 的签名不变。`*resumeBackup != ""` 时直接调 `runBackup(cfg, *bucket, "", *resumeBackup, mwOut)`，否则照旧调 `run(...)`。

`runBackup` 的顺序：
1. `preflightCheck`。
2. 续跑时检查 `resumeBackup` 目录里有 `backup_list.txt`，没有就返回错误（带目录名和文件名）。
3. `NewBackupOutput`。
4. 准备清单：续跑时 `writeResumeList(resumeBackup, cfg.BackupOutputDir)`，用 `log.Printf` 记 `backup: resume from %s: %d rows in its list, checkpoint after row %d, %d rows to back up`；否则 `copyBackupList(backupFile, cfg.BackupOutputDir)`。出错时关闭输出并返回错误。
5. `uploadBackupList` 归档 `cfg.BackupOutputDir/backup_list.txt`；第一次备份时 base 是输入文件名去掉 `.txt`，续跑时是 `backup_list`。
6. 启动 worker、checkpoint 循环（间隔从 `cfg.BackupCheckpointIntervalSec` 换算，不大于 0 时取默认值），然后才启动读清单的 goroutine。
7. worker 循环里 `Handle` 返回之后调 `rows.handled(job.row)`。
8. `wg.Wait()` 之后依次是 `checkpoints.Stop()`、`progress.Stop()`、`out.Close()`。`checkpoints.Stop()` 必须在 `out.Close()` 之前。

`fileSource`：加 `onMalformed`，在 `IncrParseFailed` 之后调用。

- [ ] **Step 4: 删除旧脚本，运行测试**

删除 `scripts/backup-retry.sh` 和 `backup_retry_script_test.go`。它们测过的三件事现在由这些测试覆盖：缺文件时报错（`TestRunBackupResumeRefusesADirectoryWithoutAList`）、只处理没做过的行（`TestRunBackupResumeBacksUpOnlyTheRowsAfterTheCheckpoint`）、被杀时写了一半的内容不算数（`TestPutBackupListKeepsEverythingWhenWritingFails`、Task 2 的 `TestWriteCheckpointReplacesALeftoverTempFile`）。

Run: 同 Step 2，再跑全量带竞态检测。Expected: PASS，`ok chunked_check_tool`

- [ ] **Step 5: 提交**

`git -C <检出目录> add -A chunked_check_tool/main.go chunked_check_tool/file_source.go chunked_check_tool/backup_checkpoint.go chunked_check_tool/main_backup_test.go chunked_check_tool/scripts chunked_check_tool/backup_retry_script_test.go`，提交信息 `feat(backup): resume an interrupted run from its checkpoint`

---

### Task 6: 真实进程被杀后的续跑

**Files:**
- Create: `backup_resume_kill_test.go`（文件开头是 `//go:build unix`）

**Interfaces:**
- Consumes: Task 5 的 `runBackup` 流程（通过真正的 `main`），`journal_kill_test.go` 里的 `waitExit`
- Produces: 只有测试

- [ ] **Step 1: 写测试**

测试自己起一个很小的假 S3（`backupKillS3`）：桶里有 60 个普通对象 `k01`…`k60`，内容相同；`HEAD /srcbucket` 回 200；`HEAD` 对象回 ETag；`GET /srcbucket/<key>` 回内容，其中 `k31` 的 GET 一直扣住不回，直到进程被杀；`PUT /dstbucket/<key>` 记下内容（`.backup_lists/` 下的归档不算对象）。它记下每一轮里的每个 GET 请求。启动子进程的函数照 `journal_kill_test.go` 的 `startKillRound` 写，只是 helper 的名字和环境变量不同。

子进程的做法和 `journal_kill_test.go` 相同：`TestBackupKillHelperProcess` 在环境变量 `CCT_BACKUP_KILL_HELPER` 非空时用 `flag.Args()` 调真正的 `main()`。

```go
func TestBackupRunSurvivesKillAndResumesToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("it starts and kills a real process; run without -short")
	}
	// 配置：check_concurrency: 2，backup_checkpoint_interval_sec: 1，
	// output_dir_timestamp: false，backup_output_dir 和 backup_bucket 各一个固定值。
	// 清单是 k01…k60 的 60 行。源桶里没有 k29：它的行会以 HEAD 404 记进 backup_failed.txt。

	// 第一轮：-backup-file。等到假 S3 正扣着 k31 的 GET，并且 backup_checkpoint.txt
	// 的内容是 30（k31 之前的行都处理完了），SIGKILL。确认进程死于 SIGKILL。
	// 第二轮：-resume-backup <同一个目录>。等它自己结束，退出码 0。
	//       它的 output 含 "read: 30" 和 "backup_ok: 30"。

	// 断言：
	// - 第一轮被杀后，目录里的 backup_ok.txt 包含 k01…k28 和 k30 的行（k32 的行
	//   可能在也可能不在，取决于它完成和被杀的先后），
	//   backup_failed.txt 有 k29 的行：checkpoint 之前的每一行，结果都在盘上。
	// - 备份桶里有 k01…k60 里除 k29 以外的全部 59 个对象，内容和源对象相同。
	// - k01…k28 和 k30 的 GET 在两轮里一共各出现 1 次（没有重做）；k29 没有 GET；
	//   k31 出现 2 次；k32 出现 1 次或 2 次。
	// - 最后目录里的 backup_list.txt 是 k31…k60 这 30 行，backup_checkpoint.txt 是 "30"。
	// - 目录里没有 .tmp 文件。
}
```

- [ ] **Step 2: 运行，确认通过**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go -C <包目录> test -run 'TestBackupRunSurvivesKillAndResumesToEnd' -count=1 -v .`
Expected: PASS，约 5 秒。等子进程的地方都带超时（60 秒）。

- [ ] **Step 3: 故意改坏三处，确认测试能抓住**

每改一处跑一次，确认它失败，然后改回来：
1. `write()` 里把 `out.FlushAndSync()` 去掉：第一轮被杀后 backup_ok.txt 缺最近几行。
2. worker 循环里把 `rows.handled(job.row)` 挪到 `Handle` 之前：checkpoint 越过没做完的行，续跑后备份桶里缺对象。
3. `runBackup` 里把 `checkpoints.Stop()` 挪到 `out.Close()` 之后：`Stop` 等不到写结果的 goroutine，测试超时失败。

- [ ] **Step 4: 提交**

`git -C <检出目录> add chunked_check_tool/backup_resume_kill_test.go`，提交信息 `test(backup): a killed run resumes from its checkpoint and loses no object`

---

### Task 7: 文档

**Files:**
- Modify: `README.md`
- Modify: `AGENTS.md`

- [ ] **Step 1: 改 README**

- 参数表加一行 `-resume-backup`；用法示例里加一条续跑的命令。
- 配置项表加一行 `backup_checkpoint_interval_sec`。
- 「backup-file 模式」的流程里加上「把清单复制成结果目录下的 `backup_list.txt`」和「运行中定期写 checkpoint」；「中断恢复」那一条改成用 `-resume-backup`。
- 「kill -9 后的续跑」一节：备份模式的做法改成 `-resume-backup`，删掉备份模式求差集的命令；`-check-file` 的求差集命令保留。

- [ ] **Step 2: 改 AGENTS.md**

- §1.2：加上续跑模式的一句话。
- §3 模块表：加 `backup_list.go`、`backup_checkpoint.go` 两行。
- §4：新增一条不变量，写清三步顺序、共用目录时的顺序、被杀后会重复处理什么。
- §5：CLI 参数和配置项表各加一行。
- §6：结果文件表加 `backup_list.txt`、`backup_checkpoint.txt`。
- §7.4：备份模式的续跑改成 `-resume-backup`，保留 `-check-file` 的求差集做法。

- [ ] **Step 3: 全量测试并提交**

Run: 全量带竞态检测。Expected: `ok chunked_check_tool`
`git -C <检出目录> add chunked_check_tool/README.md chunked_check_tool/AGENTS.md`，提交信息 `docs(backup): describe the checkpoint and -resume-backup`
