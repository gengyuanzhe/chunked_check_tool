# aws_chunked_uploader object names Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 对象名从目录层级 `{prefix}{SDK}/{类型}/{序号}` 改成一段名字 `{prefix}{SDK}_{类型}_{序号}`，例如 `aws-chunked/aws_unsigned-trailer_000000`。

**Architecture:** 名字只由 `objectKey` 一处生成，所以只改它的格式串和注释。`run`、两个 uploader、`TestUploadsAreAcceptedByARealStorage` 都通过 `objectKey` 拿名字，不用动。

**Tech Stack:** Go 1.27（`/Users/gengyuanzhe/sdk/go1.27.1/bin/go`）。

**Spec:** `docs/superpowers/specs/2026-12-10-uploader-object-key-design.md`

## Global Constraints

- 对象名是 `{prefix}{SDK}_{类型}_{序号}`，例如 `aws-chunked/aws_unsigned-trailer_000000`。
- 类型名保持现在的写法（`unsigned-trailer`、`signed`、`signed-trailer`，带连字符），各段之间用下划线连接。
- 序号保持 6 位、从 0 开始。
- SDK 留在名字里：四种组合的名字各不相同，没有一次上传覆盖另一次。
- 不改配置里 `ways` 的写法（还是 `minio/signed`），不改汇报行里的写法，不改 `prefix` 的含义（仍然以 `/` 结尾）。
- 实现性改动按 TDD：先写失败测试，再实现，再跑测试，再 commit。
- 直接在 `main` 上提交，提交后不 push。

## Review Focus

1. `prefix` 为空时名字不以分隔符开头：`objectKey("", ways[3], 20)` 是 `minio_signed-trailer_000020` —— Task 1 的 `TestObjectKeyNamesTheSdkTheWayAndTheObject`。
2. 序号超过 6 位时不被截断，名字仍然各不相同：`objectKey("p/", ways[1], 1234567)` 是 `p/minio_unsigned-trailer_1234567` —— Task 1 的同一个测试。
3. 同一个序号上四种组合的名字互不相同（用户留着 SDK 的原因）—— Task 1 的 `TestObjectNamesOfTheWaysAreAllDifferent`。它在改动前后都成立，是防止以后去掉 SDK 的护栏。
4. `ways` 的写法和 `summary` 行不变（`summary: minio/signed-trailer uploaded=2 failed=0`）—— 现有的 `TestRunUploadsOnlyTheNamedWaysInTheOrderNamed` 已经断言。

---

### Task 1: 对象名不带目录

**Files:**
- Modify: `aws_chunked_uploader/upload.go`（`objectKey` 和它的注释）
- Modify: `aws_chunked_uploader/upload_test.go`（三处写死了旧名字的断言，加一个测试）
- Modify: `aws_chunked_uploader/README.md`（对象名规则那一段、输出示例的两行）

**Interfaces:**
- Consumes: 无。
- Produces: `func objectKey(prefix string, w way, idx int) string`（签名不变），返回 `fmt.Sprintf("%s%s_%s_%06d", prefix, w.sdk, w.kind.name, idx)`。

- [ ] **Step 1: 提交设计文档和本计划**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool
git add docs/superpowers/specs/2026-12-10-uploader-object-key-design.md docs/superpowers/plans/2026-12-10-uploader-object-key.md
git commit -m "docs(uploader): design and plan for object names without directories"
```

- [ ] **Step 2: 把三处断言改成新名字，并加一个测试**

`upload_test.go` 里：

- `TestObjectKeyNamesTheSdkTheWayAndTheObject` 改成：

```go
func TestObjectKeyNamesTheSdkTheWayAndTheObject(t *testing.T) {
	if got, want := objectKey("p/", ways[0], 1), "p/aws_unsigned-trailer_000001"; got != want {
		t.Errorf("objectKey = %q, want %q", got, want)
	}
	if got, want := objectKey("", ways[3], 20), "minio_signed-trailer_000020"; got != want {
		t.Errorf("objectKey = %q, want %q", got, want)
	}
	// A number wider than six digits is not cut, so that names stay apart.
	if got, want := objectKey("p/", ways[1], 1234567), "p/minio_unsigned-trailer_1234567"; got != want {
		t.Errorf("objectKey = %q, want %q", got, want)
	}
}
```

- 在它后面加：

```go
// Two ways share the kind unsigned-trailer and differ by their SDK. The
// SDK is part of the name, so that no upload overwrites another.
func TestObjectNamesOfTheWaysAreAllDifferent(t *testing.T) {
	seen := map[string]bool{}
	for _, w := range ways {
		seen[objectKey("p/", w, 0)] = true
	}
	if len(seen) != len(ways) {
		t.Errorf("the ways name %d different objects for one number, want %d", len(seen), len(ways))
	}
}
```

- `TestRunUploadsOnlyTheNamedWaysInTheOrderNamed` 里 `want` 的四项改成：

```go
		"aws-chunked/minio_signed-trailer_000000", "aws-chunked/aws_unsigned-trailer_000000",
		"aws-chunked/minio_signed-trailer_000001", "aws-chunked/aws_unsigned-trailer_000001",
```

- `TestRunReportsAFailedUploadAndGoesOn` 里的 `"aws/unsigned-trailer/000001"` 改成 `"aws_unsigned-trailer_000001"`。

- [ ] **Step 3: 跑测试，确认失败**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/aws_chunked_uploader
/Users/gengyuanzhe/sdk/go1.27.1/bin/go test . -run 'TestObjectKeyNamesTheSdkTheWayAndTheObject|TestObjectNamesOfTheWaysAreAllDifferent|TestRunUploadsOnlyTheNamedWaysInTheOrderNamed|TestRunReportsAFailedUploadAndGoesOn' -v
```

预期：`TestObjectKeyNamesTheSdkTheWayAndTheObject`、`TestRunUploadsOnlyTheNamedWaysInTheOrderNamed`、`TestRunReportsAFailedUploadAndGoesOn` 失败（名字还是旧的带 `/` 的写法）；`TestObjectNamesOfTheWaysAreAllDifferent` 通过（见 Review Focus 第 3 条）。

- [ ] **Step 4: 实现**

`upload.go` 的 `objectKey` 按 Produces 改格式串，注释改成：名字是前缀、SDK、类型、序号，中间用下划线连接，不是目录。

- [ ] **Step 5: 跑测试，确认通过**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/aws_chunked_uploader
/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -count=1 -race ./...
```

预期：全部通过。

- [ ] **Step 6: 改 README**

- 「对象名是 `<prefix><SDK>/<方式>/<序号>`…」那一段改成新的规则和一个新例子，并说明 SDK 留在名字里是为了让四种组合的名字互不相同。
- 输出示例里的两行改成新名字。

- [ ] **Step 7: 再跑一遍全部测试**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/aws_chunked_uploader
/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -count=1 -race ./...
```

预期：全部通过。

- [ ] **Step 8: 提交**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool
git add aws_chunked_uploader/upload.go aws_chunked_uploader/upload_test.go aws_chunked_uploader/README.md
git commit -m "feat(uploader): an object's name carries its SDK and kind as words, not directories"
```
