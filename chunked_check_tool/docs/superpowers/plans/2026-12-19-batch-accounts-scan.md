# 多账户逐桶扫描 实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 一次运行按 `accounts` 配置逐个桶扫描，每个桶的结果在自己的子目录里；`-resume-dir` 按每个桶已有的文件决定接着扫、重试还是从头扫。

**Architecture:** 扫描一个桶的代码（`run`、`runCheckFile`）行为不变，内容移到两个多返回一份数据统计的新函数。新文件 `batch.go` 负责逐个桶处理、补完时的判断、整次运行的 `run.log` 和汇总。

**Tech Stack:** Go 1.27，aws-sdk-go-v2，yaml.v3。

**Spec:** `../specs/2026-12-19-batch-accounts-design.md`

## Global Constraints

- `run` 和 `runCheckFile` 的参数和返回值不变；现有直接调用它们的测试不改。
- 判断一个桶是否做完只看三样：`list_checkpoint.txt` 是空文件；`check_failed.txt`、`mp_check_failed.txt` 为空或不存在；没有做到一半的重查（`check_checkpoint.txt` 的行号小于 `check_list.txt` 的行数）。不新增用来判断的文件。
- 新一轮重查的 `check_list.txt` 用 `putRunList` 写。
- 参数顺序：`-c -bkt`、`-list-file`、`-check-file`、`-backup-file`、`-resume-list`、`-resume-dir`、`-resume-check`、`-resume-backup`。
- 原有六个参数必须和 `-bkt` 一起用，行为和输出位置不变。
- 每个任务单独提交，不 push。

## Review Focus

- `-resume-dir` 指向的目录里没有 `run.log` 或没有 `=== accounts ===`：报错退出，目录里的文件不动。
- 桶目录里的 `list_checkpoint.txt` 最后一行不完整：按读不出来处理，从头扫描，不崩溃。
- `check_failed.txt` 最后一行没有换行符：写 `check_list.txt` 时丢掉这一行并记日志。
- 存储对一个桶返回 5xx：记为 `not_scanned`，继续下一个桶；存储不应答：整次运行停下。
- 补完时桶目录里已经没有 `check_list.txt` 以外的重查文件（例如只有 `check_checkpoint.txt`）：不算有重查在进行，不崩溃。

---

### Task 1: 配置改成 accounts

**Files:**
- Modify: `config.go`
- Test: `config_test.go`，以及其他用 `LoadConfig` 读写着最外层 `ak`、`sk` 的配置的测试

**Interfaces:**
- Produces: `type Account struct{ AK, SK string; Buckets []string }`（yaml `ak`、`sk`、`buckets`）；`Config.Accounts []Account`；`Config.AK`、`Config.SK` 的 yaml 标签改为 `-`；`func validateAccounts([]Account) error`；`func (cfg *Config) buckets(only string) ([]string, error)`；`func (cfg *Config) forBucket(bucket string) *Config`（复制配置，填入该桶所属账户的 `AK`、`SK`）。

- [ ] **Step 1: 写失败的测试**：`TestLoadConfig_Accounts`（读出账户、`forBucket` 取到密钥）、`TestLoadConfig_AccountsRequired`（没有 `accounts`、`ak`/`sk`/`buckets` 没填、桶名重复、桶名是 `.`、`..` 或含 `/`、`\` 都报错）、`TestConfig_BucketsInConfigOrder`（`-bkt` 选一个不在配置里的桶时报错）。
- [ ] **Step 2: 跑测试确认失败**：`go test -run 'TestLoadConfig_Accounts|TestConfig_Buckets' .`
- [ ] **Step 3: 实现**，并把现有测试里的配置改成 `accounts` 的写法。
- [ ] **Step 4: `go test ./...` 全部通过。**
- [ ] **Step 5: 提交** `feat(config): accounts replace the top-level ak and sk`

### Task 2: 扫描和重查多返回一份统计

**Files:**
- Modify: `main.go`
- Test: `main_test.go`

**Interfaces:**
- Produces: `func scanBucket(cfg *Config, bucket, prefix, listFile, resumeList string, stdout io.Writer) (StatsSnapshot, error)`；`func checkFileBucket(cfg *Config, bucket, checkFile, resumeCheck string, stdout io.Writer) (StatsSnapshot, error)`；`func snapshotValues(snap StatsSnapshot, mode RunMode) string`（汇总数字写成 `名字=值`，`total_sec` 在最后）。`run` 和 `runCheckFile` 改为调用它们。

- [ ] **Step 1: 写失败的测试**：`TestScanBucketReturnsItsSummaryNumbers`（返回的数字和它打印的汇总相同）、`TestCheckFileBucketReturnsItsSummaryNumbers`、`TestSnapshotValuesMatchTheSummary`（三种模式下 `名字=值` 里的每个数字都出现在汇总文字里）。
- [ ] **Step 2: 跑测试确认失败。**
- [ ] **Step 3: 实现。**
- [ ] **Step 4: 全部测试通过。**
- [ ] **Step 5: 提交** `refactor: a scan and a recheck hand back their numbers`

### Task 3: 扫描运行逐个桶处理

**Files:**
- Create: `batch.go`
- Modify: `main.go`（`-bkt` 可选、新增 `-resume-dir`、六个原有参数要求 `-bkt`、用法）
- Test: `batch_test.go`、`command_line_test.go`

**Interfaces:**
- Consumes: Task 1 的 `buckets`、`forBucket`；Task 2 的 `scanBucket`、`snapshotValues`。
- Produces: `func runScanBatch(cfg *Config, onlyBucket, prefix, resumeDir string, stdout, stderr io.Writer) error`；`func isScanRunDir(dir string) bool`；`func clearBucketResults(bucketDir string) error`；`func scanBucketDone(bucketDir string) bool`。

- [ ] **Step 1: 写失败的测试**：按配置顺序扫描、每个桶用自己的密钥、结果在 `<运行目录>/<桶名>/`、每个桶目录里的文件和单桶扫描相同；`run.log` 的 `=== accounts ===`、`bucket=X start`、`bucket=X scan ok|failed <数字>`、按账户分组的汇总和 `buckets=N ok=A not_ok=B`；存储拒绝某个桶（404）时记 `not_scanned` 并继续；存储不应答时停下；有桶不是 ok 时返回错误。
- [ ] **Step 2: 跑测试确认失败。**
- [ ] **Step 3: 实现**，并改命令行：不带 `-bkt` 扫描所有桶；六个原有参数没有 `-bkt` 时报用法错误。
- [ ] **Step 4: 全部测试通过。**
- [ ] **Step 5: 提交** `feat: a scan run processes the configured buckets one after another`

### Task 4: 补完

**Files:**
- Modify: `batch.go`、`main.go`
- Test: `batch_test.go`

**Interfaces:**
- Consumes: `putRunList`、`readCheckpoint`、`seedFromJournal`、Task 3 的 `scanBucketDone`、`clearBucketResults`。
- Produces: `func checkpointUsable(bucketDir string, cfg *Config) bool`；`func recheckInProgress(bucketDir string) bool`；`func startRecheckRound(bucketDir string) error`。

- [ ] **Step 1: 写失败的测试**：做完了的桶记 `skipped`；被杀的桶从 `list_checkpoint.txt` 接着扫；进度记录读不出来时从头扫描并删掉旧结果；上一轮的 `list_failed.txt` 不会被重复重试；检查失败的对象只重查一次，这一轮新出现的失败不在这一轮重查；做到一半的重查接着做；同一个桶连续补完三次不报错也不漏对象；`prefix.txt` 决定从头扫描的范围；`-resume-dir` 配 `-prefix` 被拒绝，目录不对时被拒绝。
- [ ] **Step 2: 跑测试确认失败。**
- [ ] **Step 3: 实现。**
- [ ] **Step 4: 全部测试通过。**
- [ ] **Step 5: 提交** `feat: -resume-dir finishes every bucket of a scan run`

### Task 5: 真实进程测试

**Files:**
- Modify: `journal_kill_test.go`、`command_line_test.go`
- Test: `batch_kill_test.go`

- [ ] **Step 1: 改 `journal_kill_test.go`**：配置用 `accounts`，结果在 `<输出目录>/<桶名>/`，续跑用 `-resume-dir`。
- [ ] **Step 2: 写 `TestBatchScanSurvivesKillAndResumesToEnd`**：两个桶，被杀两次、补完两次，每个桶最后都是 `ok`，两个桶的结果合起来等于桶里全部对象。
- [ ] **Step 3: 全部测试通过（不带 `-short`）。**
- [ ] **Step 4: 提交** `test: the batch scan survives kills as a real process`

### Task 6: 文档

**Files:**
- Modify: `README.md`、`AGENTS.md`、`config.yaml`、`requirement.md`

- [ ] **Step 1: 按设计文档更新四处文档。**
- [ ] **Step 2: 提交** `docs: scanning several buckets one after another`
