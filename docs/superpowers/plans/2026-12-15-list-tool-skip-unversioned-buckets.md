# delete_marker_list_tool 跳过从来没有开启过多版本的桶 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 扫描每个桶之前先查询它的多版本状态；从来没有开启过多版本的桶直接跳过；每个桶的查询结果写进整批的 `run.log`。

**Architecture:** `S3Client` 多一个方法，发 `GetBucketVersioning` 请求并返回状态。`scanBucket` 在检查桶通过之后调用它，由 `versioningState` 把结果归成四种：`Enabled`、`Suspended`、`never_enabled`、`unknown`。只有 `never_enabled` 的桶被跳过。`runBatch` 把查询结果写进整批的日志。

**Tech Stack:** Go 1.27、aws-sdk-go-v2 v1.114.10 的 `GetBucketVersioning`。

**Spec:** `docs/superpowers/specs/2026-12-15-list-tool-skip-unversioned-buckets-design.md`

## Global Constraints

- 只有状态为空（从来没有开启过）的桶才跳过；`Enabled` 和 `Suspended` 都扫描。
- 查询出错、没有权限或返回了不认识的内容时，照常扫描，并在日志里写明原因。
- 整批 `run.log` 里每个查过的桶有一行 `bucket=<桶名> versioning=<状态>`；状态是 `unknown` 时，后面跟着 ` err=<原因>`。被跳过的桶再有一行 `bucket=<桶名> skipped_no_versioning`。
- 被跳过的桶不生成 `delete_markers.txt`，不写 `scan_status.txt`。汇总里记为 `bucket=<桶名> no_versioning`，算作已完成。
- 不运行 `go fmt`；新写的代码按 gofmt 的格式写。
- 按 TDD 做：先写失败的测试，再实现。直接在 `main` 上提交，提交后不 push。

## Review Focus

1. 存储返回了一个工具不认识的状态（例如 `Paused`）：照常扫描，日志里写 `versioning=unknown` —— Task 1 的 `TestABucketIsScannedWhenItsVersioningCannotBeRead`。
2. 查询被拒绝（403）：照常扫描，日志里写明原因 —— Task 1 的 `TestABucketIsScannedWhenItsVersioningCannotBeRead`。
3. 一个桶上一轮因为没开启多版本被跳过，后来开启了多版本：下一次补扫要扫描它 —— Task 1 的 `TestRunResumeChecksVersioningAgain`。
4. 用 `-bkt` 只指定一个没开启多版本的桶：退出码是 0，不发列举请求 —— Task 1 的 `TestARunSkipsABucketWhoseVersioningWasNeverEnabled`。

---

### Task 1: 查询多版本状态并跳过

**Files:**
- Modify: `delete_marker_list_tool/s3client.go`（新增 `BucketVersioning`）
- Modify: `delete_marker_list_tool/batch.go`
- Modify: `delete_marker_list_tool/batch_test.go`（假的 S3 服务学会回答多版本查询；三个新测试）
- Modify: `delete_marker_list_tool/lister_test.go`、`delete_marker_list_tool/main_test.go`（它们的假 S3 服务也要回答多版本查询）
- Modify: `delete_marker_list_tool/README.md`、`delete_marker_list_tool/AGENTS.md`

**Interfaces:**
- Produces:
  - `func (c *S3Client) BucketVersioning(ctx context.Context, bucket string) (string, error)`：返回 `GetBucketVersioning` 应答里的 `Status`，没有 `Status` 时是空字符串
  - `func versioningState(ctx context.Context, c *S3Client, bucket string) (string, error)`：返回 `"Enabled"`、`"Suspended"`、`versioningNeverEnabled`，或者 `versioningUnknown` 加上说明原因的错误
  - `const versioningNeverEnabled = "never_enabled"`、`versioningUnknown = "unknown"`、`statusNoVersioning = "no_versioning"`
  - `bucketResult` 多两个字段：`Versioning string`、`VersioningErr error`

- [ ] **Step 1: 提交设计文档和本计划**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool
git add docs/superpowers/specs/2026-12-15-list-tool-skip-unversioned-buckets-design.md docs/superpowers/plans/2026-12-15-list-tool-skip-unversioned-buckets.md
git commit -m "docs(list_tool): design and plan for skipping buckets that never had versioning"
```

- [ ] **Step 2: 写失败的测试**

`batch_test.go`：

- `fakeReq` 多一个字段 `Versioning bool`，表示这是查询多版本状态的请求。
- `fakeS3` 多一个字段 `versioning map[string]string`。值是 `""` 时回答「从来没有开启过」，是 `Enabled`、`Suspended` 时照着回答，是 `err` 时回答 403，是别的值时把它当作状态原样回答。不在表里的桶按 `Enabled` 回答。
- 加三个测试：

```go
// A bucket whose versioning was never enabled gets no listing request, no
// result file and no scan_status.txt. Enabled and suspended buckets are
// scanned. The answer of every query goes to the run.log of the run.
func TestARunSkipsABucketWhoseVersioningWasNeverEnabled(t *testing.T) {
	f, srv := newFakeS3(t)
	f.versioning["cd"] = ""
	f.versioning["ef"] = "Suspended"
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), accountsOf("ab", "cd", "ef"), dir)
	if err := run(cfgPath, options{}); err != nil {
		t.Fatalf("run: %v", err)
	}
	for _, req := range f.requests() {
		if req.List && req.Bucket == "cd" {
			t.Errorf("cd was listed although its versioning was never enabled: %+v", req)
		}
	}
	cd := filepath.Join(dir, "out", "cd")
	if _, err := os.Stat(filepath.Join(cd, deleteMarkersName)); !os.IsNotExist(err) {
		t.Errorf("cd got a delete_markers.txt although it was skipped: %v", err)
	}
	if _, err := os.Stat(filepath.Join(cd, scanStatusName)); !os.IsNotExist(err) {
		t.Errorf("cd got a scan_status.txt although it was skipped: %v", err)
	}
	if got := readTestFile(t, filepath.Join(dir, "out", "ab", scanStatusName)); got != "ok\n" {
		t.Errorf("scan_status.txt of ab = %q, want \"ok\\n\"", got)
	}
	if got := readTestFile(t, filepath.Join(dir, "out", "ef", scanStatusName)); got != "ok\n" {
		t.Errorf("scan_status.txt of ef = %q, want \"ok\\n\": a suspended bucket is scanned", got)
	}
	log := readTestFile(t, filepath.Join(dir, "out", "run.log"))
	for _, want := range []string{
		"bucket=ab versioning=Enabled",
		"bucket=cd versioning=never_enabled",
		"bucket=cd skipped_no_versioning",
		"bucket=ef versioning=Suspended",
		"bucket=cd no_versioning",
		"buckets=3 ok=3 not_ok=0",
	} {
		if !strings.Contains(log, want) {
			t.Errorf("the run.log of the run has no line with %q:\n%s", want, log)
		}
	}
	// Only that bucket asked for: nothing is listed and the run is a success.
	f.mu.Lock()
	f.reqs = nil
	f.mu.Unlock()
	if err := run(cfgPath, options{OnlyBucket: "cd"}); err != nil {
		t.Fatalf("run with -bkt cd: %v", err)
	}
	for _, req := range f.requests() {
		if req.List {
			t.Errorf("a listing request was sent for a bucket that was skipped: %+v", req)
		}
	}
}

// When the versioning of a bucket cannot be read, because the storage refuses
// or answers with a status the tool does not know, the bucket is scanned and
// the run.log of the run says why the status is unknown.
func TestABucketIsScannedWhenItsVersioningCannotBeRead(t *testing.T) {
	f, srv := newFakeS3(t)
	f.versioning["ab"] = "err"
	f.versioning["cd"] = "Paused"
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), accountsOf("ab", "cd"), dir)
	if err := run(cfgPath, options{}); err != nil {
		t.Fatalf("run: %v", err)
	}
	for _, bkt := range []string{"ab", "cd"} {
		if got := readTestFile(t, filepath.Join(dir, "out", bkt, scanStatusName)); got != "ok\n" {
			t.Errorf("scan_status.txt of %s = %q, want \"ok\\n\": a bucket is scanned when its versioning is unknown", bkt, got)
		}
	}
	log := readTestFile(t, filepath.Join(dir, "out", "run.log"))
	for _, want := range []string{
		"bucket=ab versioning=unknown err=",
		"StatusCode: 403",
		`bucket=cd versioning=unknown err=the storage answered with a versioning status of "Paused"`,
	} {
		if !strings.Contains(log, want) {
			t.Errorf("the run.log of the run has no line with %q:\n%s", want, log)
		}
	}
}

// A bucket skipped because its versioning was never enabled has no
// scan_status.txt. A resume asks for its versioning again: it is skipped once
// more while the answer is the same, and scanned when versioning was enabled
// in the meantime.
func TestRunResumeChecksVersioningAgain(t *testing.T) {
	f, srv := newFakeS3(t)
	f.fail["ab"] = true
	f.versioning["cd"] = ""
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), accountsOf("ab", "cd"), dir)
	out := filepath.Join(dir, "out")
	if err := run(cfgPath, options{}); err == nil {
		t.Fatal("run returned nil, want an error because ab could not be listed")
	}
	f.mu.Lock()
	delete(f.fail, "ab")
	f.reqs = nil
	f.mu.Unlock()
	if err := run(cfgPath, options{ResumeDir: out}); err != nil {
		t.Fatalf("resume: %v", err)
	}
	var versioningAsked []string
	for _, req := range f.requests() {
		if req.Versioning {
			versioningAsked = append(versioningAsked, req.Bucket)
		}
	}
	if got := strings.Join(versioningAsked, ","); got != "ab,cd" {
		t.Errorf("the resume asked for the versioning of %s, want ab,cd", got)
	}
	if _, err := os.Stat(filepath.Join(out, "cd", scanStatusName)); !os.IsNotExist(err) {
		t.Errorf("cd got a scan_status.txt although it was skipped again: %v", err)
	}

	f.mu.Lock()
	f.versioning["cd"] = "Enabled"
	f.reqs = nil
	f.mu.Unlock()
	if err := run(cfgPath, options{ResumeDir: out}); err != nil {
		t.Fatalf("second resume: %v", err)
	}
	if got := readTestFile(t, filepath.Join(out, "cd", scanStatusName)); got != "ok\n" {
		t.Errorf("scan_status.txt of cd = %q, want \"ok\\n\" once versioning was enabled", got)
	}
}
```

- [ ] **Step 3: 跑测试，确认失败**

```bash
/Users/gengyuanzhe/sdk/go1.27.1/bin/go -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/delete_marker_list_tool test . -run 'Versioning' -count=1
```

预期：编译失败，报 `undefined: f.versioning` 一类的错误；补上假的 S3 服务的新字段之后，三个测试因为还没有实现而失败。

- [ ] **Step 4: 实现**

- `s3client.go`：加 `BucketVersioning`，调用 SDK 的 `GetBucketVersioning`，返回 `string(out.Status)`。
- `batch.go`：
  - 加三个常量和 `versioningState`。
  - `bucketResult` 加 `Versioning`、`VersioningErr`。
  - `scanBucket` 在检查桶的循环之后、`NewOutput` 之前查询多版本状态，把结果写到这个桶的 `run.log`（`versioning=<状态>`）。状态是 `never_enabled` 时直接返回 `bucketResult{Status: statusNoVersioning, Versioning: versioningNeverEnabled}`。其余情况带着查询结果继续扫描。
  - `runBatch` 在 `scanBucket` 返回之后写 `bucket=%s versioning=%s`；`VersioningErr` 非空时在后面加 ` err=<原因，写成一行>`。状态是 `no_versioning` 的桶写一行 `bucket=%s skipped_no_versioning`，汇总时算作已完成。
- `lister_test.go` 的 `newMode2BFSServer` 和 `main_test.go` 里自己起的三处假 S3 服务：对带 `versioning` 参数的 GET 请求回答 `<Status>Enabled</Status>`。这些测试里的桶都是开启了多版本的。

- [ ] **Step 5: 跑全部测试，并确认带标签能编译**

```bash
/Users/gengyuanzhe/sdk/go1.27.1/bin/go -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/delete_marker_list_tool test . -count=1
/Users/gengyuanzhe/sdk/go1.27.1/bin/go -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/delete_marker_list_tool vet -tags integration ./...
```

预期：`ok`，`vet` 没有输出。

- [ ] **Step 6: 改 `README.md` 和 `AGENTS.md`**

- `README.md`：在「输出文件」一节之后说明查询多版本状态这件事：什么时候跳过、四种状态的写法、被跳过的桶在汇总里是 `no_versioning`、补扫时会再查询一次、密钥需要这项权限。工具对存储发的请求从两种变成三种。
- `AGENTS.md`：第 3 节的表里 `s3client.go` 和 `batch.go` 两行各加上新函数；第 5 节加一条不变量：只有从来没有开启过多版本的桶才跳过，暂停的桶要扫，查不到时照常扫；第 6 节写明私有存储在这个接口上和 AWS 一致（用户 2026-12-15 告知，没有实测）。

- [ ] **Step 7: Commit**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool
git add delete_marker_list_tool
git commit -m "feat(list_tool): a bucket whose versioning was never enabled is skipped, and the versioning of every bucket goes to the run.log"
```
