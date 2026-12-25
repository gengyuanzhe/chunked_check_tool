# 备份后读回核对 实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 备份一个对象的最后一步，把备份对象的八项内容信息、标签和访问权限读回来，和上传时带过去的值比；对不上的行记 `backup_failed.txt`（`stage=verify`）。

**Architecture:** 每个备份 worker 多一个绑在备份桶上的客户端（同一个节点、同一个在途请求上报）。`S3API.GetObjectACL` 多返回一份 SDK 解析后的访问权限，供字节不同时做结构比较。核对逻辑放在新文件 `backup_verify.go`，由 `BackupChecker.backup` 在写完访问权限之后、写 `backup_ok.txt` 之前调用。配置开关 `verify_backup_metadata`（布尔，默认开）关掉时这三次读都不发。

**Tech Stack:** Go 1.27，aws-sdk-go-v2（`service/s3` v1.114.10 的 `types.AccessControlPolicy`），`gopkg.in/yaml.v3`。

**Spec:** `../specs/2026-12-25-backup-verify-design.md`

## Global Constraints

- 不新增汇总数字、结果文件；`backup_ok.txt`、`backup_failed.txt`、`mismatch.txt` 的行格式不变。
- 不做旧格式兼容，不加已删配置项的守卫（根 `AGENTS.md` §4）。
- 新的请求不设自己的超时（不出现 `context.WithTimeout` / `WithDeadline`）。
- 请求失败原样返回，不重试、不换节点；没有应答或 5xx 算节点故障，4xx 不算（`verdictFromErr`）。
- 注释别写太多：每个函数一两句，测试用例靠名字表达；格式和取舍写进 `AGENTS.md`、`README.md` 各一处。
- 不跑不带参数的 `go fmt`；只对新建的文件跑 `gofmt -w <文件>`。
- 每个任务单独提交到 `main`，不 push；`git add` 只加本任务列出的文件。提交信息用英文。
- Go 命令在 `chunked_check_tool/` 下执行，`git` 命令在仓库根执行。Go 二进制是 `/Users/gengyuanzhe/sdk/go1.27.1/bin/go`。
- 每个任务做完跑 `go test . -count=1`；最后一个任务做完跑 `go test -race ./...`。

## Review Focus

- 源对象没有的项不比：存储给备份对象补的默认值不算错（Task 1 `TestVerifyContentHeadersComparesOnlyWhatWasUploaded`）。
- 自定义元数据整张表比：备份对象多出一项也算对不上（Task 1 `TestVerifyUserMetadataNeedsTheSameMap`）。
- 标签不看顺序，但多一对、少一对、值不同都算对不上（Task 1 `TestVerifyTagsIgnoresOrder`）。
- 访问权限：字节不同但结构相同（显示名、元素顺序、空白不同）算通过；Owner 的 ID 或任一条授权不同算对不上（Task 1 `TestVerifyACLAcceptsEqualBytesOrEqualStructure`）。
- 核对读失败时按请求错误处理（进慢速模式与否按 `verdictFromErr`），对不上不算节点故障（Task 1 `TestBackupCheckerVerify*`、slow-mode 表）。
- 开关关掉时一次读都不发（Task 1 `TestBackupCheckerWithoutVerifyReadsNothing`）。

**执行时的调整（2026-12-25）**：任务 1 和任务 2 合成一个提交。开关默认开，四个 HTTP 层假 S3 不改的话全量测试是红的（走完整流程的测试和两个被杀测试都用 YAML 配置，核对默认就是开的），所以它们的改动并进任务 1，任务 2 的两个测试也在同一个提交里。下面任务 2 的原文保留，提交一步以任务 1 的为准。

---

### Task 1: 开关、第二个客户端和核对逻辑

**Files:**
- Create: `backup_verify.go`
- Create: `backup_verify_test.go`
- Modify: `config.go`（`Config` 字段、`LoadConfig` 的预设默认）、`main.go`（`printConfig` 的快照行、备份 worker 的第二个客户端）、`s3client.go`（`S3API.GetObjectACL`、`S3Client.GetObjectACL`）、`backup.go`（`BackupChecker` 字段、`NewBackupChecker`、`backup`）
- Modify: `fakes3_test.go`（`ACLPolicies`、`GetObjectACL`、`newBackupTwin`）、`lister_test.go`（`scriptedS3.GetObjectACL`）、`backup_test.go`（`newBackupTestEnv`）、`slowmode_test.go`（`NewBackupChecker` 的调用点、slow-mode 表）
- Test: `config_test.go`、`backup_verify_test.go`、`backup_test.go`、`slowmode_test.go`

**Interfaces:**
- Consumes: `ObjectHead`、`UploadMeta`、`uploadMeta`、`Tag`（`object_meta.go`）；`S3API`（`s3client.go`）。
- Produces:

```go
// config.go
Config.VerifyBackupMetadata bool `yaml:"verify_backup_metadata"` // LoadConfig pre-sets true; a hand-built Config keeps false

// s3client.go — S3API and S3Client
GetObjectACL(ctx context.Context, key string) ([]byte, *types.AccessControlPolicy, error)

// backup.go
func NewBackupChecker(worker, backup S3API, out *Output, stats *Stats, cfg *Config) *BackupChecker

// backup_verify.go
type verifyMismatch struct{ what, source, backup string } // Error(): "verify: <what> differs: source <source>, backup <backup>"
func (c *BackupChecker) verify(ctx context.Context, key string, meta UploadMeta, tags []Tag, readTags bool, acl []byte, policy *types.AccessControlPolicy) error
func verifyContentHeaders(want UploadMeta, got ObjectHead) error
func verifyUserMetadata(want, got map[string]string) error
func verifyTags(want, got []Tag) error
func verifyACL(wantRaw []byte, want *types.AccessControlPolicy, gotRaw []byte, got *types.AccessControlPolicy) error

// fakes3_test.go
FakeS3.ACLPolicies map[string]*types.AccessControlPolicy // what GetObjectACL answers as the parsed policy; nil when unset
func newBackupTwin(f *FakeS3) *FakeS3                      // a second fake holding the same Heads, Tags, ACLs and ACLPolicies
```

- [ ] **Step 1: 写失败的测试**

`config_test.go` 的 `TestLoadConfig_VerifyBackupMetadata`（文件里没有这个键 → `true`；`verify_backup_metadata: false` → `false`；`true` → `true`）和 `TestPrintConfigNamesTheVerifyBackupMetadataSwitch`（快照里有 `verify_backup_metadata`）。

`backup_verify_test.go` 四个表驱动测试，断言比较函数返回 `nil` 或 `*verifyMismatch`（用 `errors.As`）：
- `TestVerifyContentHeadersComparesOnlyWhatWasUploaded`：七项各一组「相同 → nil」「不同 → mismatch」；上传时为空、备份对象上有值 → nil；`want.ContentEncoding` 是 `gzip`、备份对象上是 `aws-chunked` → mismatch。
- `TestVerifyUserMetadataNeedsTheSameMap`：相同 → nil；nil 和空表 → nil；备份对象多一项 → mismatch；值不同 → mismatch。
- `TestVerifyTagsIgnoresOrder`：顺序不同 → nil；少一对、多一对、值不同 → mismatch。
- `TestVerifyACLAcceptsEqualBytesOrEqualStructure`：字节相同 → nil；字节不同（显示名、顺序、空白不同）而结构相同 → nil；Owner 的 ID 不同、少一条授权、权限不同 → mismatch；字节不同且有一边没有解析后的结构 → mismatch；备份对象的正文是空的 → mismatch。

`backup_test.go`（`newBackupTestEnv` 改成 `NewBackupChecker(f, newBackupTwin(f), out, stats, cfg)`，并把 `cfg.VerifyBackupMetadata` 设为 `true`；另加 `newBackupTestEnvWithBackup(t, f, b *FakeS3)` 给要指定备份端替身的测试）：
- `TestBackupCheckerVerifiesTheBackupObject`：源对象有标签时，备份端替身的 `Seq` 是 `["head", "tagging", "acl"]`；没有标签时是 `["head", "acl"]`；`backup_ok.txt` 是原始行。
- `TestBackupCheckerVerifyFindsADifferentContentHeader`：备份端替身的 HEAD 里内容类型是 `text/plain`，上传的是 `image/jpeg` → `backup_failed.txt` 是原始行，`backup_failed.log` 含 `stage=verify`、两个值，不写 `backup_ok.txt`，`Handle` 返回 `nodeAnswered` 和 nil。
- `TestBackupCheckerVerifyFindsDifferentTags`、`TestBackupCheckerVerifyFindsDifferentAccessPermissions`：同上，备份端替身的标签 / 访问权限和源对象不同。
- `TestBackupCheckerVerifyReadFailureFailsTheRow`：备份端替身 `HeadErr` 是 503 → `stage=verify`，`Handle` 返回 `nodeFailed`。
- `TestBackupCheckerWithoutVerifyReadsNothing`：`cfg.VerifyBackupMetadata = false` → 备份端替身的 `Seq` 为空。

`slowmode_test.go`：`TestBackupCheckerHandleReturnsOnlyTheErrorThatPutsTheWorkerInSlowMode` 的表加一个可选字段 `backup *FakeS3`（不设时用 `newBackupTwin`），加九行：核对 HEAD、读标签、读访问权限各三种（没有应答、503、4xx），前两种 `nodeFailed`，第三种 `nodeAnswered`，`file` 都是 `backup_failed.txt`。其他调 `NewBackupChecker` 的地方补上第二个参数 `newBackupTwin(f)`。

- [ ] **Step 2: 跑测试确认失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test . -run 'Verify|TestLoadConfig_Verify|TestPrintConfigNamesTheVerify' -count=1`
Expected: FAIL（编译错误：`verifyMismatch` 未定义、`GetObjectACL` 的返回值个数不对、`NewBackupChecker` 的参数个数不对）。

- [ ] **Step 3: 实现**

`config.go`：加字段；`LoadConfig` 在 `yaml.Unmarshal` 之前 `cfg.VerifyBackupMetadata = true`。`main.go`：`printConfig` 多打一行 `verify_backup_metadata`；备份 worker 循环里给 `NewBackupChecker` 传第二个客户端 `newWorker(cfg, i, cfg.BackupBucket, stats, backupBusy.slot(i), nil, out.ListLogger())`。

`s3client.go`：`GetObjectACL` 返回 `body, out.AccessControlPolicy, nil`（出错时三个零值）。

`backup_verify.go`：`verify` 先 `c.backup.HeadObject` 并比内容信息；`readTags` 时 `c.backup.GetObjectTagging` 并比标签；再 `c.backup.GetObjectACL` 并比访问权限；请求错误原样返回，差异返回 `*verifyMismatch`。`verifyContentHeaders` 只比 `want` 非空的项；`verifyUserMetadata` 用 `maps.Equal`（nil 和空表相等）；`verifyTags` 按「名字到值」比，不看顺序；`verifyACL` 先比字节，再比结构：Owner 的 ID 相等，且每条授权的（被授权者类型、ID、URI、邮箱、权限）排序后逐条相等，显示名不比。

`backup.go`：`backup()` 里 `GetObjectACL` 拿三个返回值；`PutObjectACL` 成功之后，`c.cfg.VerifyBackupMetadata` 为真时调 `verify`；出错时 `errors.As` 到 `*verifyMismatch` 就 `c.fail(task, "verify", err)` 并返回 `nodeAnswered, nil`，否则 `return c.fail(task, "verify", err)`。

替身按 Interfaces 改；`FakeS3.GetObjectACL` 返回 `f.ACLPolicies[key]` 作为解析后的结构（没有就是 nil）。

- [ ] **Step 4: 跑测试确认通过**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test . -count=1`
Expected: PASS（四个 HTTP 层假 S3 的改动也在这一步，见任务 2 的 Step 3）。

- [ ] **Step 5: 提交**

```bash
git add chunked_check_tool/backup_verify.go chunked_check_tool/backup_verify_test.go chunked_check_tool/config.go chunked_check_tool/main.go chunked_check_tool/s3client.go chunked_check_tool/backup.go chunked_check_tool/fakes3_test.go chunked_check_tool/lister_test.go chunked_check_tool/backup_test.go chunked_check_tool/slowmode_test.go chunked_check_tool/config_test.go chunked_check_tool/s3client_test.go chunked_check_tool/main_backup_test.go chunked_check_tool/backup_resume_kill_test.go chunked_check_tool/batch_backup_kill_test.go chunked_check_tool/batch_backup_test.go chunked_check_tool/backup_smoke_test.go
git commit -m "feat(backup): read the backup object's metadata back and check it against what was uploaded"
```

---

### Task 2: 四个 HTTP 层的假 S3、完整流程和真实端点

**Files:**
- Modify: `main_backup_test.go`（`fakeBackupS3Server` 和共用的记录/应答辅助）、`backup_resume_kill_test.go`（`backupKillS3`）、`batch_backup_kill_test.go`（`batchBackupKillS3`）、`batch_backup_test.go`（`batchBackupS3`）
- Modify: `backup_smoke_test.go`（`TestBackupRelayRealS3`）
- Test: `main_backup_test.go`

**Interfaces:**
- Consumes: Task 1 的流程和 `Config.VerifyBackupMetadata`。
- Produces: 四个假 S3 都记录备份桶上每个对象上传时的请求头（内容类型、缓存策略、下载时的文件名、内容编码、语言、`Expires`、网页跳转地址、`x-amz-meta-*`、`x-amz-tagging`）和 `PUT ?acl` 的正文，并能对备份桶应答 `HEAD`（带这些头；有标签时带 `x-amz-tagging-count`）、`GET ?tagging`（按上传时的 `x-amz-tagging` 解码成 `TagSet`）、`GET ?acl`（写进去的正文；没写过就回 `aclXML`）。辅助函数放在 `main_backup_test.go`，四个假 S3 共用。

- [ ] **Step 1: 写失败的测试**

`main_backup_test.go` 的 `TestRunBackupFileVerifiesTheBackupObject`：照 `TestRunBackupFileEndToEnd` 起一次 `-backup-file` 运行，配置里 `verify_backup_metadata: true`，清单一行、对象在源桶里。断言运行成功、`backup_ok.txt` 有这一行、假服务器收到了备份桶上的 `HEAD`、`GET ?acl` 两个核对读（没有标签时不读标签）。第二个子测试让假服务器对备份桶的 `HEAD` 回一个不同的内容类型：这一行落进 `backup_failed.txt`，`backup_failed.log` 含 `stage=verify`。

`backup_smoke_test.go` 的 `TestBackupRelayRealS3`：`cfg.VerifyBackupMetadata = true`；种子对象 `reg-meta` 不再带网页跳转地址（minio 的 HEAD 不返回它）。

- [ ] **Step 2: 跑测试确认失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test . -run 'TestRunBackupFile|TestBackupRelayRealS3|TestBackupRunSurvives|TestBatchBackup' -count=1`
Expected: FAIL（备份桶上的 `HEAD` / `GET ?acl` 没有应答或被当成对象下载，这一行进了 `backup_failed.txt`）。

- [ ] **Step 3: 实现**

四个假 S3 的 handler 各加：备份桶的 `PUT`（对象或 `?acl`）记录请求头和正文；备份桶的 `HEAD`、`GET ?tagging`、`GET ?acl` 按记录应答。这些请求不计入对象下载次数，也不参与「扣住某个 GET」的条件；`batchBackupS3.requests` 照计。`backupKillS3` 和 `batchBackupKillS3` 用 YAML 配置跑真实进程，核对默认就是开的，两处都要能应答。

- [ ] **Step 4: 跑测试确认通过**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test . -count=1`
Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add chunked_check_tool/main_backup_test.go chunked_check_tool/backup_resume_kill_test.go chunked_check_tool/batch_backup_kill_test.go chunked_check_tool/batch_backup_test.go chunked_check_tool/backup_smoke_test.go
git commit -m "test: the backup run's HTTP-level fakes answer the read-back of the backup object"
```

---

### Task 3: 文档

**Files:**
- Modify: `README.md`（`## backup-file 模式`）
- Modify: `AGENTS.md`（不变量 33；§3 的 `backup.go`、`s3client.go`、`config.go` 行和新文件 `backup_verify.go` 的行；§5 配置表的 `verify_backup_metadata` 行）
- Modify: `docs/ai-test-guide.md`（A2 备份）

**Interfaces:**
- Consumes: Task 1、2 的最终行为。
- Produces: 无。

- [ ] **Step 1: 改 `README.md`**

在 `## backup-file 模式` 里写：写完访问权限之后读回备份对象的八项内容信息、标签和访问权限，和上传时带过去的值比；对不上的行进 `backup_failed.txt`，`backup_failed.log` 的 `stage` 是 `verify`，日志写明哪一项、两边的值；备份对象留在桶里；开关 `verify_backup_metadata` 默认开，关掉时不做这一步（每个对象少三次请求）；源对象没有的项不比；自定义元数据整张表比；标签不看顺序；访问权限先比字节再比结构。

- [ ] **Step 2: 改 `AGENTS.md`**

不变量 33 加一段「读回核对」：流程位置、三次读、比较规则、`stage=verify` 的分流（对不上算节点应答过，读失败按请求错误）、开关、测试名。§3 加 `backup_verify.go` 的行；`backup.go`、`s3client.go`、`config.go` 的行跟着改。§5 配置表加 `verify_backup_metadata`（默认 `true`）。

- [ ] **Step 3: 改 `docs/ai-test-guide.md`**

A2 的期望里加一条：工具会读回备份对象的元数据做核对，全部一致才写 `backup_ok.txt`；对不上的行在 `backup_failed.txt` 里，`backup_failed.log` 里 `stage=verify`。

- [ ] **Step 4: 跑全量测试**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race ./...`
Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add chunked_check_tool/README.md chunked_check_tool/AGENTS.md chunked_check_tool/docs/ai-test-guide.md
git commit -m "docs: the backup reads the backup object's metadata back and checks it"
```
