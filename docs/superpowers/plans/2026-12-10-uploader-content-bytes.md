# aws_chunked_uploader content_bytes Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `aws_chunked_uploader` 的配置多一个 `content_bytes` 数组，用来指定上传内容由哪些字节组成，每项一个字节（字符本身或 `0x` 加两位十六进制）。

**Architecture:** `Config` 多一个 `ContentBytes []string`（YAML 名 `content_bytes`）。`LoadConfig` 把每一项解析成一个字节，存进未导出的 `Config.bodyBytes []byte`（和现有的 `Config.ways` 一样在检查通过后填）。`content()` 改成 `content(size int64, bytes []byte)`，按数组顺序循环填满 `size`；数组为空时保持现在的 `byte(i*7)`。

**Tech Stack:** Go 1.27（`/Users/gengyuanzhe/sdk/go1.27.1/bin/go`），`gopkg.in/yaml.v3`，aws-sdk-go-v2，minio-go v7。

**Spec:** `docs/superpowers/specs/2026-12-10-uploader-content-bytes-design.md`

## Global Constraints

- 配置字段名 `content_bytes`，类型 `[]string`。
- 每一项恰好一个字节：
  - `0x` 或 `0X` 开头，后面必须正好两位十六进制数字，取这个字节。
  - 否则必须正好是一个字节（`len(s) == 1`），取这个字节。
  - 其他一律报错，报错里带上 `content_bytes` 和这一项的原文（`%q`）。
- 不写 `content_bytes`、或写了但为空（`[]`，或后面什么都没有）时，内容保持现在的 `byte(i*7)`。
- 所有对象共用同一份内容；不随机，不按对象变化。
- 十六进制只认带 `0x` 前缀的写法，`ff`、`0d0a` 都不接受。
- 不加引号的数字（`1`、`0xff`）yaml.v3 原样按文本读进 `[]string`，所以不用加引号；`?` 不加引号会被读成空的键，读配置时报错。
- 实现性改动按 TDD：先写失败测试，再实现，再跑测试，再 commit。
- 直接在 `main` 上提交，提交后不 push。
- 文档和注释用平实语言。

## Review Focus

这些是规格没逐条写、但用的人会碰到的输入，每一条都要有测试钉住：

1. 不加引号的 `0xff`、`1`：按文本读进来，解析成 `0xff`、`0x31`，不报错 —— Task 1。
2. 不加引号的 `?`：读配置时报错，不悄悄上传别的东西 —— Task 1。
3. `content_bytes` 写了但为空：和不写一样，内容是全部字节值 —— Task 1。
4. 高位字节和大小写十六进制：`0x80`、`0X0D` 都接受（YAML 字符串是 UTF-8，单个高字节只能写成十六进制） —— Task 1。
5. `object_size` 比数组短：截断到 `object_size`，不报错 —— Task 2。

---

### Task 1: 配置里读入 content_bytes

**Files:**
- Modify: `aws_chunked_uploader/config.go`
- Test: `aws_chunked_uploader/config_test.go`

**Interfaces:**
- Consumes: 无（第一个任务）。
- Produces:
  - `Config.ContentBytes []string`（YAML 名 `content_bytes`）
  - `Config.bodyBytes []byte`：`LoadConfig` 填好；没配置时为 `nil`。Task 2 和 Task 3 用它。
  - `func parseContentByte(s string) (byte, error)`

- [ ] **Step 1: 提交设计文档和本计划**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool
git add docs/superpowers/specs/2026-12-10-uploader-content-bytes-design.md docs/superpowers/plans/2026-12-10-uploader-content-bytes.md
git commit -m "docs(uploader): design and plan for naming the bytes of an object's content"
```

- [ ] **Step 2: 写失败测试**

加到 `aws_chunked_uploader/config_test.go`（`import` 里补 `"bytes"` 和 `"strconv"`）。这三个测试各自在函数开头定义 `const good = "endpoints:\n  - 127.0.0.1:9100\nak: a\nsk: b\n"`（和现有 `TestLoadConfigRejectsWhatItCannotWorkWith` 里的那三行一样）。

```go
// content_bytes names the bytes an object's content is made of, each as
// the character itself or as 0x and two hex digits. A number written
// without quotes reaches the tool as its text, so it works as it is.
func TestLoadConfigContentBytes(t *testing.T) {
	const good = "endpoints:\n  - 127.0.0.1:9100\nak: a\nsk: b\n"
	cfg, err := LoadConfig(writeConfig(t, good+
		"content_bytes: [a, b, 1, 2, \"?\", 0xff, \"0X0D\", 0x80]\n"))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	want := []byte{'a', 'b', '1', '2', '?', 0xff, 0x0d, 0x80}
	if !bytes.Equal(cfg.bodyBytes, want) {
		t.Errorf("content_bytes = % x, want % x", cfg.bodyBytes, want)
	}
}

// Left out, or written with nothing in it, the content is what it has
// always been: every byte value.
func TestLoadConfigWithoutContentBytes(t *testing.T) {
	const good = "endpoints:\n  - 127.0.0.1:9100\nak: a\nsk: b\n"
	for _, yaml := range []string{good, good + "content_bytes: []\n", good + "content_bytes:\n"} {
		cfg, err := LoadConfig(writeConfig(t, yaml))
		if err != nil {
			t.Fatalf("LoadConfig of %q: %v", yaml, err)
		}
		if len(cfg.bodyBytes) != 0 {
			t.Errorf("LoadConfig of %q gave content bytes % x, want none", yaml, cfg.bodyBytes)
		}
	}
}

// An entry that is not exactly one byte stops the run before anything is
// sent, and the error names the entry as it was written.
func TestLoadConfigRejectsAContentByteThatIsNotOneByte(t *testing.T) {
	const good = "endpoints:\n  - 127.0.0.1:9100\nak: a\nsk: b\n"
	for _, entry := range []string{"", "ab", "ff", "0d0a", "0x", "0x1", "0xfff", "0xzz", "255", "\r\n", "é", "\t "} {
		t.Run(strconv.Quote(entry), func(t *testing.T) {
			_, err := LoadConfig(writeConfig(t, good+"content_bytes: ["+strconv.Quote(entry)+"]\n"))
			if err == nil {
				t.Fatal("LoadConfig returned no error")
			}
			for _, want := range []string{"content_bytes", strconv.Quote(entry)} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the error does not say %s:\n%v", want, err)
				}
			}
		})
	}
}

// A question mark without quotes is an empty key to YAML, not a byte, so
// it cannot be uploaded by accident.
func TestLoadConfigRejectsAnUnquotedQuestionMark(t *testing.T) {
	const good = "endpoints:\n  - 127.0.0.1:9100\nak: a\nsk: b\n"
	_, err := LoadConfig(writeConfig(t, good+"content_bytes:\n  - ?\n"))
	if err == nil {
		t.Fatal("LoadConfig of an unquoted ? returned no error")
	}
}
```

- [ ] **Step 3: 跑测试，确认失败**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/aws_chunked_uploader
/Users/gengyuanzhe/sdk/go1.27.1/bin/go test . -run 'TestLoadConfigContentBytes|TestLoadConfigWithoutContentBytes|TestLoadConfigRejectsAContentByteThatIsNotOneByte|TestLoadConfigRejectsAnUnquotedQuestionMark' -v
```

预期：编译失败，`cfg.bodyBytes undefined` / `undefined: parseContentByte`（此时 `parseContentByte` 还没写，预期就是编译不过）。

- [ ] **Step 4: 实现**

在 `aws_chunked_uploader/config.go` 里：

- `Config` 加字段 `ContentBytes []string \`yaml:"content_bytes"\``（放在 `Ways` 后面），和未导出字段 `bodyBytes []byte`（放在 `ways` 后面）。
- 加 `parseContentByte(s string) (byte, error)`：`s` 以 `0x` 或 `0X` 开头时，`s[2:]` 必须正好两位十六进制数字（用 `strconv.ParseUint(s[2:], 16, 8)` 并检查长度）；否则 `len(s)` 必须等于 1。不满足时返回错误，错误信息里用 `%q` 带上 `s`。
- `LoadConfig` 在 `cfg.check()` 通过之后、`ways` 填写的同一个位置，遍历 `cfg.ContentBytes` 调 `parseContentByte`，出错时返回 `fmt.Errorf("content_bytes: %w", err)`，成功时把字节追加到 `cfg.bodyBytes`。
- `cfg.check()` 不动。

- [ ] **Step 5: 跑测试，确认通过**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/aws_chunked_uploader
/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race ./...
```

预期：全部通过，包括现有测试。

- [ ] **Step 6: 提交**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool
git add aws_chunked_uploader/config.go aws_chunked_uploader/config_test.go
git commit -m "feat(uploader): content_bytes names the bytes an object's content is made of"
```

---

### Task 2: 内容按数组循环填满

**Files:**
- Modify: `aws_chunked_uploader/upload.go`（`content` 和 `run`）
- Modify: `aws_chunked_uploader/real_s3_test.go:65`（`content` 的调用处）
- Test: `aws_chunked_uploader/upload_test.go`

**Interfaces:**
- Consumes: `cfg.bodyBytes []byte`（Task 1）。
- Produces: `func content(size int64, bs []byte) []byte` —— `bs` 为空时是 `size` 个 `byte(i*7)`；否则第 i 个字节是 `bs[i%len(bs)]`。参数不要叫 `bytes`，会和同文件的 `bytes` 包重名。

- [ ] **Step 1: 写失败测试**

加到 `aws_chunked_uploader/upload_test.go`（`bytes` 已在 import 里）：

```go
// The content is the bytes given, repeated to the size asked for. With
// none given it is what it has always been: every byte value in turn.
func TestContentRepeatsTheBytes(t *testing.T) {
	cases := []struct {
		size  int64
		bytes []byte
		want  []byte
	}{
		{7, []byte("ab"), []byte("abababa")},
		{2, []byte("abc"), []byte("ab")}, // shorter than the list: cut short
		{3, nil, []byte{0, 7, 14}},
	}
	for _, c := range cases {
		if got := content(c.size, c.bytes); !bytes.Equal(got, c.want) {
			t.Errorf("content(%d, % x) = % x, want % x", c.size, c.bytes, got, c.want)
		}
	}
}

// Every object of a run carries the configured bytes, the same for all.
func TestRunUploadsTheConfiguredBytes(t *testing.T) {
	cfg, err := LoadConfig(writeConfig(t, "endpoints:\n  - 10.0.0.1:8080\nak: a\nsk: b\nobject_size: 6\ncount: 2\n"+
		"content_bytes: [a, b, \"0x0d\", \"0x0a\"]\n"))
	if err != nil {
		t.Fatal(err)
	}
	up := &fakeUploader{}
	var lines []string
	if failed := run(context.Background(), cfg, "bkt", up, logLines(&lines)); failed != 0 {
		t.Fatalf("run reports %d failed uploads:\n%s", failed, strings.Join(lines, "\n"))
	}
	want := []byte("ab\r\nab")
	if len(up.bodies) != 2*len(ways) {
		t.Fatalf("%d uploads were made, want %d", len(up.bodies), 2*len(ways))
	}
	for i, b := range up.bodies {
		if !bytes.Equal(b, want) {
			t.Errorf("upload %d carries % x, want % x", i, b, want)
		}
	}
}
```

`fakeUploader`（同文件）加一个字段 `bodies [][]byte`，并在它的 `upload` 开头加一行 `f.bodies = append(f.bodies, body)`（现在第 5 个参数是 `_ []byte`，改成 `body []byte`）。

- [ ] **Step 2: 跑测试，确认失败**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/aws_chunked_uploader
/Users/gengyuanzhe/sdk/go1.27.1/bin/go test . -run 'TestContentRepeatsTheBytes|TestRunUploadsTheConfiguredBytes' -v
```

预期：编译失败，`too many arguments in call to content` / `not enough arguments`。

- [ ] **Step 3: 实现**

- `upload.go`：`content(size int64, bs []byte) []byte` 按上面的 Produces 实现，注释改成说明两种情况。
- `upload.go` 的 `run`：`body := content(cfg.ObjectSize, cfg.bodyBytes)`。
- `real_s3_test.go:65`：`want := content(cfg.ObjectSize, cfg.bodyBytes)`。

- [ ] **Step 4: 跑测试，确认通过**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/aws_chunked_uploader
/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race ./...
```

预期：全部通过。`TestUploadsAreAcceptedByARealStorage` 没设 `S3_ENDPOINT` 时跳过。

- [ ] **Step 5: 提交**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool
git add aws_chunked_uploader/upload.go aws_chunked_uploader/upload_test.go aws_chunked_uploader/real_s3_test.go
git commit -m "feat(uploader): an object's content repeats the configured bytes"
```

---

### Task 3: 模板、配置回显、文档

**Files:**
- Modify: `aws_chunked_uploader/config.yaml`
- Modify: `aws_chunked_uploader/config.go`（`configLines`）
- Test: `aws_chunked_uploader/config_test.go`
- Modify: `aws_chunked_uploader/README.md`
- Modify: `aws_chunked_uploader/AGENTS.md`（§5）

**Interfaces:**
- Consumes: `cfg.ContentBytes`、`cfg.bodyBytes`（Task 1）。
- Produces: 无（最后一个任务）。

- [ ] **Step 1: 写失败测试**

在 `config_test.go` 里：

- `TestTheShippedConfigTemplateLoads` 末尾加：模板必须带 `content_bytes`，`len(cfg.bodyBytes) == 0` 时 `t.Errorf("the template names no content bytes")`。
- 新加：

```go
// The config echo says which bytes the content is made of.
func TestConfigLinesNameTheContentBytes(t *testing.T) {
	cfg := &Config{
		Endpoints: []string{"10.0.0.1:8080"}, Scheme: "https", AK: "ABCDEFGHIJKLMNOPQRST", SK: "0123456789abcdef",
		Prefix: "p/", ObjectSize: 4096, Count: 2, ContentBytes: []string{"a", "0xff"},
	}
	if got := strings.Join(configLines(cfg), "\n"); !strings.Contains(got, "content_bytes: a, 0xff") {
		t.Errorf("the config echo does not name the content bytes:\n%s", got)
	}
	cfg.ContentBytes = nil
	if got := strings.Join(configLines(cfg), "\n"); !strings.Contains(got, "content_bytes: all byte values") {
		t.Errorf("the config echo does not say the content is every byte value:\n%s", got)
	}
}
```

- [ ] **Step 2: 跑测试，确认失败**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/aws_chunked_uploader
/Users/gengyuanzhe/sdk/go1.27.1/bin/go test . -run 'TestTheShippedConfigTemplateLoads|TestConfigLinesNameTheContentBytes' -v
```

预期：两个测试失败（模板还没有 `content_bytes`，回显里没有这一行）。

- [ ] **Step 3: 实现模板和回显**

- `config.yaml` 末尾（`ways` 之后）加：

```yaml
# 对象内容由哪些字节组成，按顺序循环填满 object_size。每一项是一个字节：
# 写字符本身（a、b），或 0x 加两位十六进制（0xff）。数字和十六进制不加引号也能读对，
# "?" 必须加引号。删掉这两行，内容就是 0-255 全部字节值循环。
content_bytes:
  - a
  - b
  - "?"
  - 0xff
```

- `config.go` 的 `configLines` 在 `ways` 那一行后面加一行：有 `ContentBytes` 时是 `"content_bytes: " + strings.Join(cfg.ContentBytes, ", ")`，没有时是 `"content_bytes: all byte values"`。

- [ ] **Step 4: 跑测试，确认通过**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/aws_chunked_uploader
/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race ./...
```

预期：全部通过。

- [ ] **Step 5: 改文档**

- `README.md` 的 `### config.yaml` 小节：示例里加 `content_bytes`，并在默认值那段后面加一段说明——每一项一个字节、两种写法、`?` 要加引号、0x80 及以上的字节只能写十六进制（YAML 字符串是 UTF-8，写不出单个高字节）、不写时是全部字节值。
- `AGENTS.md` §5 的配置字段说明里补上 `content_bytes`；§1 的表格里「工具里的名字 / 请求头」那一段不用动。

- [ ] **Step 6: 再跑一遍全部测试**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/aws_chunked_uploader
/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race ./...
```

预期：全部通过。

- [ ] **Step 7: 提交**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool
git add aws_chunked_uploader/config.yaml aws_chunked_uploader/config.go aws_chunked_uploader/config_test.go aws_chunked_uploader/README.md aws_chunked_uploader/AGENTS.md
git commit -m "docs(uploader): the template, the config echo and the docs name content_bytes"
```
