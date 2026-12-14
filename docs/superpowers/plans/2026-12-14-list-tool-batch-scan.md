# delete_marker_list_tool 批量扫描 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 一次运行按顺序扫完配置里所有账户的桶，每个桶的结果放在自己的子目录里，某个桶失败不影响其他桶，`-resume-dir` 用一条命令补扫没扫完的桶。

**Architecture:** 配置从一组 `ak`、`sk` 改成 `accounts` 列表。新文件 `batch.go` 负责逐个桶执行：给每个桶生成一份带所属账户密钥和子目录的配置，调用现在的单桶扫描流程，结束后写 `scan_status.txt`。`-resume-dir` 按每个桶的 `scan_status.txt` 决定跳过、从 `list_failed.txt` 接着扫，还是从头扫。扫描、写结果文件、打印进度的代码不改。

**Tech Stack:** Go 1.27、aws-sdk-go-v2 v1.114.10、gopkg.in/yaml.v3。测试用 `httptest` 起一个假的 S3 服务，不需要真的存储。

**Spec:** `docs/superpowers/specs/2026-12-14-list-tool-batch-scan-design.md`

## Global Constraints

- 命令行参数只有 `-c`、`-bkt`、`-prefix`、`-retry`、`-resume-dir`。
- 每个桶的结果在 `<output_dir>_<时间戳>/<桶名>/`，文件和现在扫一个桶时一样，多一个 `scan_status.txt`。
- `scan_status.txt` 的内容只有 `ok` 或 `failed`，在结果文件全部写完并关闭之后才写。
- 整批的 `run.log` 每一行以时间开头，格式是 `2006/01/02 15:04:05`，后面是 `名字=值`。错误信息里的换行换成空格。
- 日志里的 `sk` 一律显示为 `***`。
- 不改 `lister.go`、`output.go`、`s3client.go`、`queue.go`、`progress.go`、`stats.go`、`latency.go`、`retry.go`。
- 不给旧的配置写法做兼容。
- 不运行 `go fmt`，也不对已有的文件运行 `gofmt -w`：有的旧文件本来就不是 gofmt 的格式，不要顺手改。新文件写成 gofmt 的格式。
- 实现性改动按 TDD：先写失败的测试，再实现，再跑测试，再 commit。
- 直接在 `main` 上提交，提交后不 push。commit message 用英文，`feat(list_tool):` 或 `docs(list_tool):` 开头，不加署名尾注。
- 下面的 go 命令都在 `delete_marker_list_tool` 目录下运行，写的是 `-C` 的形式。go 是 `/Users/gengyuanzhe/sdk/go1.27.1/bin/go`。

## Review Focus

1. `-bkt` 写的桶不在配置里：报错，一个桶也不扫 —— Task 2 的 `TestRunRejectsABucketThatIsNotListed`。
2. 存储地址连不上（检查桶时没有得到任何 HTTP 应答）：整批停下并报错，不记成「没扫成」后继续下一个桶 —— Task 2 的 `TestRunStopsWhenTheStorageCannotBeReached`。
3. 带 `-retry` 的运行：它是接着扫，上一轮已经扫到的结果不能被删掉 —— Task 3 的 `TestRunRetryAppendsWithOutDeletingOldResults`。
4. `-resume-dir` 指向的目录不是一次运行的目录（路径写错，或者是一个空目录）：报错，不在里面从头扫 —— Task 4 的 `TestRunResumeRejectsADirectoryThatIsNotARun`。
5. `scan_status.txt` 的内容不是 `ok` 也不是 `failed`（写到一半进程被杀），或者写的是 `failed` 但 `list_failed.txt` 不在了、或者是空文件：当作这一轮没有扫完，删掉旧结果后从头扫 —— Task 4 的 `TestRunResumeRescansABucketWithAnUnusableStatus`。

---

### Task 1: 配置改成 `accounts`

**Files:**
- Modify: `delete_marker_list_tool/config.go`
- Modify: `delete_marker_list_tool/config_test.go`
- Modify: `delete_marker_list_tool/config.yaml`（最上面的用法注释，`ak`、`sk` 两行）
- Modify: `delete_marker_list_tool/README.md`（「配置」一节）
- Modify: `delete_marker_list_tool/AGENTS.md`（第 5 节加一条，第 6 节改一条）

**Interfaces:**
- Consumes: 无。
- Produces:
  - `type Account struct { AK string; SK string; Buckets []string }`，yaml 键是 `ak`、`sk`、`buckets`
  - `Config.Accounts []Account`，yaml 键是 `accounts`
  - `Config.AK`、`Config.SK` 保留，yaml 标签改成 `"-"`，不再从配置文件读
  - `func validateAccounts(accounts []Account) error`
  - `func (cfg *Config) forBucket(bucket string) *Config`
  - `func (cfg *Config) buckets(only string) ([]string, error)`

- [ ] **Step 1: 提交设计文档的补充和本计划**

设计文档里补了三处：整批日志每行的固定格式、`-retry` 不删旧结果、没扫完时报出的错误。

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool
git add docs/superpowers/specs/2026-12-14-list-tool-batch-scan-design.md docs/superpowers/plans/2026-12-14-list-tool-batch-scan.md
git commit -m "docs(list_tool): plan for scanning the buckets of several accounts in one run"
```

- [ ] **Step 2: 写失败的测试**

`config_test.go` 顶部加一个测试用的账户，后面的任务也会用到它：

```go
const testAccounts = "accounts:\n  - ak: a\n    sk: s\n    buckets: [testbucket]\n"
```

现有测试的配置里，`ak: a`、`sk: s` 两行换成 `accounts` 的四行。直接写在原始字符串里，或者用 `testAccounts` 拼接都可以。`TestLoadConfig_HappyPath` 里是 `myak`、`mysk`，同样换掉。

然后加四个测试：

```go
// accounts names every account with its keys and its buckets, in the order
// they are written. Keys written outside accounts are not read.
func TestLoadConfigAccounts(t *testing.T) {
	cfg, err := LoadConfig(writeConfigFile(t, `
endpoints: ["1.2.3.4:80"]
accounts:
  - ak: ak1
    sk: sk1
    buckets: [ab, cd, ef]
  - ak: ak2
    sk: sk2
    buckets: [gh]
list_type: 2
max_keys: 500
`))
	if err != nil {
		t.Fatal(err)
	}
	want := []Account{
		{AK: "ak1", SK: "sk1", Buckets: []string{"ab", "cd", "ef"}},
		{AK: "ak2", SK: "sk2", Buckets: []string{"gh"}},
	}
	if len(cfg.Accounts) != len(want) {
		t.Fatalf("LoadConfig read %d accounts, want %d", len(cfg.Accounts), len(want))
	}
	for i, w := range want {
		g := cfg.Accounts[i]
		if g.AK != w.AK || g.SK != w.SK || strings.Join(g.Buckets, ",") != strings.Join(w.Buckets, ",") {
			t.Errorf("account %d = %+v, want %+v", i, g, w)
		}
	}
	if cfg.AK != "" || cfg.SK != "" {
		t.Errorf("LoadConfig read the keys %q and %q from outside accounts", cfg.AK, cfg.SK)
	}
}

// An account list is refused when it is missing, when an account is not
// filled in, when a bucket is listed twice or when a bucket's name cannot be
// a directory name.
func TestLoadConfigRejectsBadAccounts(t *testing.T) {
	const head = "endpoints: [\"1.2.3.4:80\"]\nlist_type: 2\nmax_keys: 500\n"
	const one = "  - ak: a\n    sk: b\n    buckets: [ab]\n"
	cases := []struct{ name, yaml, want string }{
		{"no accounts", head + "ak: a\nsk: b\n", "accounts must have at least one entry"},
		{"no ak", head + "accounts:\n  - sk: b\n    buckets: [ab]\n", "accounts[0]: ak, sk and buckets are required"},
		{"no sk", head + "accounts:\n  - ak: a\n    buckets: [ab]\n", "accounts[0]: ak, sk and buckets are required"},
		{"no buckets", head + "accounts:\n  - ak: a\n    sk: b\n", "accounts[0]: ak, sk and buckets are required"},
		{"empty bucket name", head + "accounts:\n  - ak: a\n    sk: b\n    buckets: [\"\"]\n", `bucket "" cannot be used as a directory name`},
		{"a slash in a bucket name", head + "accounts:\n  - ak: a\n    sk: b\n    buckets: [a/b]\n", `bucket "a/b" cannot be used as a directory name`},
		{"a bucket named two dots", head + "accounts:\n  - ak: a\n    sk: b\n    buckets: [..]\n", `bucket ".." cannot be used as a directory name`},
		{"a bucket listed twice", head + "accounts:\n" + one + "  - ak: c\n    sk: d\n    buckets: [ab]\n", `bucket "ab" is listed more than once`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := LoadConfig(writeConfigFile(t, c.yaml))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("LoadConfig = %v, want an error that says %q", err, c.want)
			}
		})
	}
}

// forBucket gives a bucket the keys of its account and a directory of its own
// inside the directory of the run, and leaves the other settings as they are.
func TestConfigForBucket(t *testing.T) {
	cfg := &Config{
		OutputDir: "/out_20261214_103000", OutputDirTimestamp: true, ListType: 2,
		Accounts: []Account{
			{AK: "ak1", SK: "sk1", Buckets: []string{"ab", "cd"}},
			{AK: "ak2", SK: "sk2", Buckets: []string{"gh"}},
		},
	}
	got := cfg.forBucket("gh")
	if got.AK != "ak2" || got.SK != "sk2" {
		t.Errorf("forBucket(gh) has the keys %q and %q, want ak2 and sk2", got.AK, got.SK)
	}
	if got.OutputDir != "/out_20261214_103000/gh" || got.OutputDirTimestamp {
		t.Errorf("forBucket(gh) writes to %q with the timestamp on = %v, want /out_20261214_103000/gh and false", got.OutputDir, got.OutputDirTimestamp)
	}
	if got.ListType != 2 {
		t.Errorf("forBucket(gh) lost the other settings: list_type = %d, want 2", got.ListType)
	}
	if cfg.AK != "" || cfg.OutputDir != "/out_20261214_103000" {
		t.Errorf("forBucket changed the config it was called on")
	}
}

// buckets lists the buckets in the order of the config, or only the one asked
// for. A bucket that is not in the config is an error.
func TestConfigBuckets(t *testing.T) {
	cfg := &Config{Accounts: []Account{
		{Buckets: []string{"ab", "cd", "ef"}},
		{Buckets: []string{"gh"}},
	}}
	got, err := cfg.buckets("")
	if err != nil || strings.Join(got, ",") != "ab,cd,ef,gh" {
		t.Errorf("buckets(\"\") = %v, %v; want [ab cd ef gh] and no error", got, err)
	}
	got, err = cfg.buckets("gh")
	if err != nil || strings.Join(got, ",") != "gh" {
		t.Errorf("buckets(\"gh\") = %v, %v; want [gh] and no error", got, err)
	}
	if _, err := cfg.buckets("zz"); err == nil || !strings.Contains(err.Error(), `bucket "zz" is not listed in accounts`) {
		t.Errorf("buckets(\"zz\") = %v, want an error that says the bucket is not listed", err)
	}
}
```

- [ ] **Step 3: 跑测试，确认新测试失败**

```bash
/Users/gengyuanzhe/sdk/go1.27.1/bin/go -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/delete_marker_list_tool test . -run 'TestLoadConfig|TestConfig' -count=1
```

预期：编译失败，报 `undefined: Account`。

- [ ] **Step 4: 实现 `config.go`**

- 加 `Account` 类型和 `Config.Accounts`。`Config.AK`、`Config.SK` 的 yaml 标签改成 `"-"`，注释写明它们不从配置文件读，由 `forBucket` 按桶填入。
- `LoadConfig` 里把 `cfg.AK == "" || cfg.SK == ""` 那个检查换成 `validateAccounts(cfg.Accounts)`。错误文字用测试里的那四句，都以 `config: ` 开头。
- `validateAccounts` 依次检查：列表不为空；每一项的 `ak`、`sk`、`buckets` 都填了；每个桶名能当目录名（不是空、不是 `.` 或 `..`，不含 `/` 和 `\`）；同一个桶名只出现一次。
- `forBucket` 返回 `cfg` 的一份拷贝：`AK`、`SK` 取桶所属的账户，`OutputDir` 是 `cfg.OutputDir` 下以桶名命名的子目录，`OutputDirTimestamp` 是 false。
- `buckets` 按配置的顺序返回所有桶；`only` 非空时只返回它，它不在配置里时报 `bucket %q is not listed in accounts`。

- [ ] **Step 5: 跑测试，确认全部通过**

```bash
/Users/gengyuanzhe/sdk/go1.27.1/bin/go -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/delete_marker_list_tool test . -run 'TestLoadConfig|TestConfig' -count=1
```

预期：`PASS`。

- [ ] **Step 6: 改 `config.yaml`、`README.md`、`AGENTS.md`**

- `config.yaml`：最上面用法注释里的 `-c config.yaml -bkt <bucket>` 改成 `-c config.yaml [-bkt <bucket>]`。把 `# AK/SK；sk 在 run.log 里掩码为 ***` 这行注释和它下面的 `ak:`、`sk:` 两行换成下面的写法，AK 和 SK 的值沿用文件里原来的：

```yaml
# 账户列表：每项是一组 AK/SK 和它下面的桶。工具按这里的顺序逐个桶扫描。
# 桶名在列表里只能出现一次。sk 在 run.log 里掩码为 ***
accounts:
  - ak: <access-key>
    sk: <secret-key>
    buckets: [<bucket>]
```

- `README.md` 的「配置」一节：示例里 `ak`、`sk` 两行换成上面这样的 `accounts`（账户 1 的桶是 `ab`、`cd`、`ef`，账户 2 的桶是 `gh`）；字段表删掉 `ak` / `sk` 一行，加上 `accounts`（必填，每项有 `ak`、`sk`、`buckets`）；把「可直接复用 chunked_check_tool 的 config.yaml……」那句换成：`accounts` 是必填的，`chunked_check_tool` 的 `config.yaml` 里没有它，不能直接拿来用。
- `AGENTS.md` 第 5 节加一条不变量：密钥只从 `accounts` 读；`Config.AK`、`Config.SK` 不对应任何配置项，由 `forBucket` 填；同一个桶名在配置里只能出现一次，因为桶名是结果子目录的名字。第 6 节的「未知 YAML 字段被忽略——可复用 chunked_check_tool 的 config.yaml」改成「未知 YAML 字段被忽略；`accounts` 必填」。

- [ ] **Step 7: Commit**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool
git add delete_marker_list_tool/config.go delete_marker_list_tool/config_test.go delete_marker_list_tool/config.yaml delete_marker_list_tool/README.md delete_marker_list_tool/AGENTS.md
git commit -m "feat(list_tool): the config lists accounts with their buckets"
```

---

### Task 2: 逐个桶扫描

这个任务做完后，一次运行会按顺序扫完配置里的所有桶。检查桶时存储给了应答但桶不可用（例如 404），记为没扫成并继续下一个桶；没有得到应答（存储地址连不上），整批停下。

**Files:**
- Create: `delete_marker_list_tool/batch.go`
- Create: `delete_marker_list_tool/batch_test.go`
- Modify: `delete_marker_list_tool/main.go`
- Modify: `delete_marker_list_tool/main_test.go`
- Modify: `delete_marker_list_tool/integration_test.go`
- Modify: `delete_marker_list_tool/encoding_pagination_it_test.go`
- Modify: `delete_marker_list_tool/README.md`（「运行命令」「命令参数」「输出文件」三节）
- Modify: `delete_marker_list_tool/AGENTS.md`（第 3、4、5 节）

**Interfaces:**
- Consumes: Task 1 的 `Config.forBucket`、`Config.buckets`；现有的 `resolveEntries`、`printConfigSnapshot`、`NewS3Client`、`NewOutput`、`Lister.Run`、`Stats.PrintSummary`。
- Produces:
  - `type options struct { OnlyBucket string; Prefix string; RetryPath string }`
  - `func checkOptions(opts options) error`
  - `func run(cfgPath string, opts options) error`（取代现在的 `run(cfgPath, bucket, entries)`）
  - `const scanStatusName = "scan_status.txt"`、`statusOK = "ok"`、`statusFailed = "failed"`、`statusNotScanned = "not_scanned"`
  - `type bucketResult struct { Bucket string; Status string; Markers int64; ListFailed int64; Err error }`
  - `func runBatch(cfg *Config, opts options, stdout, stderr io.Writer) error`
  - `func scanBucket(bcfg *Config, bucket string, entries []RetryEntry, stdout, stderr io.Writer) (bucketResult, error)`
  - `func logBatchf(w io.Writer, format string, args ...any)`
  - `func isHTTPResponse(err error) bool`

- [ ] **Step 1: 写测试用的假 S3 服务和失败的测试**

新建 `batch_test.go`：

```go
// fakeReq 是假的 S3 服务收到的一个请求。List 表示它是列举请求。
type fakeReq struct {
	Method, Bucket, Auth, Prefix string
	List                          bool
}

// fakeS3 是假的 S3 服务，按到达顺序记下每个请求。
// HEAD：missing 里的桶回 404，其他桶回 200。
// 列举：fail 里的桶回 500；其他桶回一个删除标记，对象名是 <桶名>.txt，版本号是 dm-<桶名>。
type fakeS3 struct {
	mu      sync.Mutex
	reqs    []fakeReq
	missing map[string]bool
	fail    map[string]bool
}

func newFakeS3(t *testing.T) (*fakeS3, *httptest.Server) {
	t.Helper()
	f := &fakeS3{missing: map[string]bool{}, fail: map[string]bool{}}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return f, srv
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	q := r.URL.Query()
	bucket := strings.SplitN(strings.TrimPrefix(r.URL.Path, "/"), "/", 2)[0]
	f.reqs = append(f.reqs, fakeReq{
		Method: r.Method, Bucket: bucket, Auth: r.Header.Get("Authorization"),
		Prefix: q.Get("prefix"), List: q.Has("versions"),
	})
	w.Header().Set("Content-Type", "application/xml")
	switch {
	case r.Method == http.MethodHead && f.missing[bucket]:
		http.Error(w, "NoSuchBucket", http.StatusNotFound)
	case !q.Has("versions"):
		w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">us-east-1</LocationConstraint>`))
	case f.fail[bucket]:
		http.Error(w, `<Error><Code>InternalError</Code><Message>boom</Message></Error>`, http.StatusInternalServerError)
	default:
		fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?>
<ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
<Name>%s</Name><Prefix></Prefix><IsTruncated>false</IsTruncated>
<DeleteMarker><Key>%s.txt</Key><VersionId>dm-%s</VersionId><IsLatest>true</IsLatest><LastModified>2026-01-02T15:04:05.000Z</LastModified></DeleteMarker>
</ListVersionsResult>`, bucket, bucket, bucket)
	}
}

func (f *fakeS3) requests() []fakeReq {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]fakeReq(nil), f.reqs...)
}

// twoAccounts 是两个账户：账户 1 有 ab、cd、ef，账户 2 有 gh。
const twoAccounts = "accounts:\n  - ak: ak1\n    sk: sk1\n    buckets: [ab, cd, ef]\n  - ak: ak2\n    sk: sk2\n    buckets: [gh]\n"

// accountsOf 写一个账户，密钥是 a 和 s，桶是 buckets。
func accountsOf(buckets ...string) string {
	return "accounts:\n  - ak: a\n    sk: s\n    buckets: [" + strings.Join(buckets, ", ") + "]\n"
}

// writeBatchConfig 把一份配置写到 dir/config.yaml：一个 endpoint、accounts
// 和 more 里的其他配置项。输出目录是 dir 下的 out，不加时间戳。
func writeBatchConfig(t *testing.T, endpoint, accounts string, dir string, more ...string) string {
	t.Helper()
	lines := append([]string{
		"endpoints:", "  - " + endpoint, "scheme: http", accounts,
		"list_type: 2", "max_keys: 500", "list_concurrency: 1",
		"output_dir: " + filepath.Join(dir, "out"), "output_dir_timestamp: false",
	}, more...)
	p := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(p, []byte(strings.Join(lines, "\n")+"\n"), 0644); err != nil {
		t.Fatal(err)
	}
	return p
}

// readTestFile 读 path，读不到时让测试失败。
func readTestFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// markerRow 是假的 S3 服务为 bucket 返回的那个删除标记在 delete_markers.txt 里的一行。
func markerRow(bucket string) string {
	return bucket + "\x1f" + bucket + ".txt\x1fdm-" + bucket + "\x1f2026-01-02T15:04:05Z\n"
}

// oneLineWithTime 匹配整批 run.log 里的一行：时间加一个空格，后面是内容。
var oneLineWithTime = regexp.MustCompile(`^\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2} \S`)

// Every bucket is scanned in the order of the config, with the keys of its
// own account, and its results go to a directory of its own.
func TestRunScansEveryBucketInOrderWithItsOwnAccount(t *testing.T) {
	f, srv := newFakeS3(t)
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), twoAccounts, dir)
	if err := run(cfgPath, options{}); err != nil {
		t.Fatalf("run: %v", err)
	}
	akOf := map[string]string{"ab": "ak1", "cd": "ak1", "ef": "ak1", "gh": "ak2"}
	var checked []string
	for _, req := range f.requests() {
		if req.Bucket == "" {
			continue
		}
		if !strings.Contains(req.Auth, "Credential="+akOf[req.Bucket]+"/") {
			t.Errorf("the request on %s was signed with another account: %q", req.Bucket, req.Auth)
		}
		if req.Method == http.MethodHead {
			checked = append(checked, req.Bucket)
		}
	}
	if got := strings.Join(checked, ","); got != "ab,cd,ef,gh" {
		t.Errorf("the buckets were taken in the order %s, want ab,cd,ef,gh", got)
	}
	for _, bkt := range []string{"ab", "cd", "ef", "gh"} {
		bucketDir := filepath.Join(dir, "out", bkt)
		if got, want := readTestFile(t, filepath.Join(bucketDir, "delete_markers.txt")), markerRow(bkt); got != want {
			t.Errorf("delete_markers.txt of %s = %q, want %q", bkt, got, want)
		}
		if got := readTestFile(t, filepath.Join(bucketDir, scanStatusName)); got != "ok\n" {
			t.Errorf("scan_status.txt of %s = %q, want \"ok\\n\"", bkt, got)
		}
		if log := readTestFile(t, filepath.Join(bucketDir, "run.log")); !strings.Contains(log, "=== summary ===") || !strings.Contains(log, "sk=***") {
			t.Errorf("the run.log of %s has no summary or shows the secret key: %q", bkt, log)
		}
	}
}

// The run.log of the run names the accounts with the secret key masked, then
// every bucket as it starts and as it ends, then a summary. Every line begins
// with the time.
func TestRunBatchLogLines(t *testing.T) {
	_, srv := newFakeS3(t)
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), twoAccounts, dir)
	if err := run(cfgPath, options{}); err != nil {
		t.Fatalf("run: %v", err)
	}
	log := readTestFile(t, filepath.Join(dir, "out", "run.log"))
	for _, want := range []string{
		"=== accounts ===",
		"account=0 ak=ak1 sk=*** buckets=[ab, cd, ef]",
		"account=1 ak=ak2 sk=*** buckets=[gh]",
		"bucket=ab start",
		"bucket=ab done markers=1 list_failed=0",
		"bucket=gh done markers=1 list_failed=0",
		"=== batch summary ===",
		"bucket=gh ok",
		"buckets=4 ok=4 not_ok=0",
	} {
		if !strings.Contains(log, want) {
			t.Errorf("the run.log of the run has no line with %q:\n%s", want, log)
		}
	}
	if strings.Contains(log, "sk1") || strings.Contains(log, "sk2") {
		t.Errorf("the run.log of the run shows a secret key:\n%s", log)
	}
	for i, line := range strings.Split(strings.TrimRight(log, "\n"), "\n") {
		if !oneLineWithTime.MatchString(line) {
			t.Errorf("line %d of the run.log does not begin with the time: %q", i+1, line)
		}
	}
}

// -bkt narrows the run to one bucket of the config.
func TestRunOnlyBucket(t *testing.T) {
	_, srv := newFakeS3(t)
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), twoAccounts, dir)
	if err := run(cfgPath, options{OnlyBucket: "ef"}); err != nil {
		t.Fatalf("run: %v", err)
	}
	if got := readTestFile(t, filepath.Join(dir, "out", "ef", scanStatusName)); got != "ok\n" {
		t.Errorf("scan_status.txt of ef = %q, want \"ok\\n\"", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "out", "ab")); !os.IsNotExist(err) {
		t.Errorf("ab was given a directory although only ef was asked for: %v", err)
	}
	log := readTestFile(t, filepath.Join(dir, "out", "run.log"))
	if strings.Contains(log, "bucket=ab start") || !strings.Contains(log, "buckets=1 ok=1 not_ok=0") {
		t.Errorf("the run.log of the run tells another story than one bucket scanned:\n%s", log)
	}
}

// A bucket that is not in the config is refused before anything is scanned.
func TestRunRejectsABucketThatIsNotListed(t *testing.T) {
	_, srv := newFakeS3(t)
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), twoAccounts, dir)
	err := run(cfgPath, options{OnlyBucket: "zz"})
	if err == nil || !strings.Contains(err.Error(), `bucket "zz" is not listed in accounts`) {
		t.Errorf("run = %v, want an error that says the bucket is not listed", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "out", "run.log")); !os.IsNotExist(err) {
		t.Errorf("something was written although the bucket is not in the config: %v", err)
	}
}

// A retry file belongs to one bucket, and -retry and -prefix cannot be used
// together.
func TestCheckOptions(t *testing.T) {
	cases := []struct {
		name string
		opts options
		want string
	}{
		{"retry and prefix", options{OnlyBucket: "ab", Prefix: "p/", RetryPath: "r.txt"}, "-retry and -prefix cannot be used together"},
		{"retry without the bucket", options{RetryPath: "r.txt"}, "-retry needs -bkt: a retry file belongs to one bucket"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := checkOptions(c.opts)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("checkOptions = %v, want an error that says %q", err, c.want)
			}
		})
	}
	for _, opts := range []options{{}, {Prefix: "p/"}, {OnlyBucket: "ab", RetryPath: "r.txt"}} {
		if err := checkOptions(opts); err != nil {
			t.Errorf("checkOptions(%+v) = %v, want no error", opts, err)
		}
	}
}

// The storage answered that a bucket cannot be used (here 404): nothing of it
// is scanned, the next buckets are scanned, and the run ends with an error
// that counts the buckets that are not ok.
func TestRunBucketNotScannedDoesNotStopTheBatch(t *testing.T) {
	f, srv := newFakeS3(t)
	f.missing["cd"] = true
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), twoAccounts, dir)
	err := run(cfgPath, options{})
	if err == nil || !strings.Contains(err.Error(), "1 of 4 buckets are not ok") {
		t.Fatalf("run = %v, want an error that says one of four buckets is not ok", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "out", "cd", "delete_markers.txt")); !os.IsNotExist(err) {
		t.Errorf("cd was scanned although the storage said it cannot be used: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "out", "cd", scanStatusName)); !os.IsNotExist(err) {
		t.Errorf("cd got a scan_status.txt although it was not scanned: %v", err)
	}
	for _, bkt := range []string{"ef", "gh"} {
		if got := readTestFile(t, filepath.Join(dir, "out", bkt, scanStatusName)); got != "ok\n" {
			t.Errorf("scan_status.txt of %s = %q, want \"ok\\n\"", bkt, got)
		}
	}
	log := readTestFile(t, filepath.Join(dir, "out", "run.log"))
	for _, want := range []string{"bucket=cd not_scanned err=", "bucket=cd not_scanned\n", "buckets=4 ok=3 not_ok=1"} {
		if !strings.Contains(log, want) {
			t.Errorf("the run.log of the run has no line with %q:\n%s", want, log)
		}
	}
}

// The storage did not answer at all: the run stops with that error. It is not
// counted as a bucket that was not scanned, and no other bucket is started.
func TestRunStopsWhenTheStorageCannotBeReached(t *testing.T) {
	_, srv := newFakeS3(t)
	addr := srv.Listener.Addr().String()
	srv.Close()
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, addr, twoAccounts, dir)
	err := run(cfgPath, options{})
	if err == nil || strings.Contains(err.Error(), "buckets are not ok") {
		t.Fatalf("run = %v, want the error of the unreachable storage", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "out", "cd")); !os.IsNotExist(err) {
		t.Errorf("cd was started although the storage cannot be reached: %v", err)
	}
}
```

同时改 `main_test.go`：

- 加 `batchConfigLines(endpoint string) []string`，返回 `endpoints` 的两行、`scheme: http` 和 `testAccounts`（`config_test.go` 里的常量，在同一个包里）。
- 七个调用 `run` 的测试（`TestRun_EndToEnd_HappyPath`、`TestRun_RejectsInvalidListType`、`TestRun_BucketDoesNotExist`、`TestRun_ShortResponseWarning`、`TestRun_WireDecodeFailedWarning`、`TestRun_Mode2_StartupEndpointFailureExits`、`TestRun_RetryMode_ScansRetryPrefixes`）里，自己拼的配置开头换成 `batchConfigLines(...)`，调用改成 `run(cfgPath, options{})`。`TestRun_BucketDoesNotExist` 的配置里桶名换成 `nonexistentbucket`。
- 这些测试里读结果文件的路径，`out` 后面加一层 `testbucket`，例如 `filepath.Join(dir, "out", "testbucket", "run.log")`。
- `TestRun_RetryMode_ScansRetryPrefixes` 改成把 retry 文件交给参数：`run(cfgPath, options{OnlyBucket: "testbucket", RetryPath: retryPath})`，retry 文件的内容是 `a%2F\nb%2F\n`。

- [ ] **Step 2: 跑测试，确认失败**

```bash
/Users/gengyuanzhe/sdk/go1.27.1/bin/go -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/delete_marker_list_tool test . -run 'TestRun|TestCheckOptions' -count=1
```

预期：编译失败，报 `undefined: options`。

- [ ] **Step 3: 实现 `main.go` 和 `batch.go`**

`main.go`：

- 加 `options`。`-bkt`、`-prefix`、`-retry` 用 `flag.StringVar` 存进去；`-bkt` 不再必填。用法提示改成 `usage: -c config.yaml [-bkt <bucket>] [-prefix <p> | -bkt <bucket> -retry <file>]`。
- 每个参数的说明文字（加 `-h` 时会显示）固定写成下面这样，让人看出 `-retry` 后面跟的是某一个桶的文件：

```
-c       config yaml path
-bkt     scan only this bucket; it must be listed in accounts (default: every bucket)
-prefix  list prefix of every bucket scanned (default empty = whole bucket)
-retry   list_failed.txt of the bucket named by -bkt: go on scanning that bucket from the failed positions in it (needs -bkt)
```
- `checkOptions` 按 `TestCheckOptions` 里的两条规则报错，错误文字相同。
- `run(cfgPath, opts)`：先 `checkOptions`，再 `LoadConfig`，再 `runBatch(cfg, opts, os.Stdout, os.Stderr)`。`resolveEntries` 留在 `main.go`，由 `runBatch` 调用。

`batch.go`：

- `logBatchf` 写一行：时间（`time.Now().Format("2006/01/02 15:04:05")`）、一个空格、格式化的内容、换行。
- `isHTTPResponse` 用 `errors.As` 判断 err 是不是 `*awshttp.ResponseError`（`lister.go` 的 `recordListFailed` 里这样用过）。
- `runBatch` 依次做这些事：
  1. `cfg.buckets(opts.OnlyBucket)`，出错就返回。
  2. 创建 `cfg.OutputDir`，打开里面的 `run.log`（追加写）。整批的日志同时写到 `stdout` 和这个文件。
  3. 写 `=== accounts ===` 和每个账户一行：`account=<序号> ak=<AK> sk=*** buckets=[<桶名，逗号加空格分隔>]`。
  4. 对每个桶：写 `bucket=<桶名> start`；`resolveEntries(opts.Prefix, opts.RetryPath)`；`cfg.forBucket(桶名)`；`scanBucket`。`scanBucket` 返回错误时整批停止并返回这个错误。然后按结果写一行：
     - `ok`：`bucket=<桶名> done markers=<n> list_failed=<m>`
     - `failed`：`bucket=<桶名> failed markers=<n> list_failed=<m>`
     - `not_scanned`：`bucket=<桶名> not_scanned err=<错误信息，换行换成空格>`
  5. 全部做完后写 `=== batch summary ===`，每个桶一行 `bucket=<桶名> <状态>`，最后一行 `buckets=<总数> ok=<ok 的个数> not_ok=<其余的个数>`。
  6. 有桶不是 `ok` 时返回错误 `%d of %d buckets are not ok`。
- `scanBucket` 是现在 `run` 里从创建输出目录到 `stats.PrintSummary` 的那一段，搬过来后改这几处：
  - 输出目录、`AK`、`SK` 都取自参数 `bcfg`；`os.Stdout`、`os.Stderr` 换成参数。
  - 检查桶时出错：`isHTTPResponse(err)` 为 false 就返回这个错误（外面会整批停止）；为 true 就返回 `bucketResult{Bucket: bucket, Status: statusNotScanned, Err: err}`。桶不存在时同样返回 `statusNotScanned`。
  - `Lister.Run` 的返回值不再直接返回，留到后面决定状态。
  - 写完汇总之后：`Lister.Run` 返回了错误，或者这一轮失败的列举请求数大于 0，状态就是 `failed`，否则是 `ok`。把状态写进 `bcfg.OutputDir` 下的 `scan_status.txt`，内容是状态加换行；写失败就返回这个错误。
  - 返回 `bucketResult`，`Markers` 是这一轮找到的删除标记数，`ListFailed` 是这一轮失败的列举请求数。

- [ ] **Step 4: 跑测试，确认通过**

```bash
/Users/gengyuanzhe/sdk/go1.27.1/bin/go -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/delete_marker_list_tool test . -count=1
```

预期：`PASS`。`TestRunStopsWhenTheStorageCannotBeReached` 里 SDK 会重试几次，多花几秒是正常的。

- [ ] **Step 5: 改两个只对着 minio 运行的测试文件**

这两个文件有 `//go:build integration` 标签，平时不编译，但要对上新入口。

- `integration_test.go` 的三处、`encoding_pagination_it_test.go` 的一处：配置里的 `ak: …`、`sk: …` 两行换成 `accounts:` 的写法，桶写该测试自己的 `bucket` 变量（值为 `testbucket` 的那处写 `[testbucket]`）。
- 三处 `run(cfgPath, <bucket>, entries)` 改成 `run(cfgPath, options{OnlyBucket: <bucket>, RetryPath: retryPath})`。前面读 retry 文件的 `entries, err := readRetryEntries(retryPath)` 可以删掉；`TestIntegration_Mode2_PageLevelMarkerResume` 用 `entries` 核对了解析结果，那几行留着。
- 读结果文件的路径里，`out`（或 `outDir`）后面加一层 `bucket`。

- [ ] **Step 6: 确认带标签也能编译**

```bash
/Users/gengyuanzhe/sdk/go1.27.1/bin/go -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/delete_marker_list_tool vet -tags integration ./...
```

预期：没有输出。

- [ ] **Step 7: 改 `README.md` 和 `AGENTS.md`**

- `README.md`：「运行命令」里去掉必填的 `-bkt`，加上「只扫其中一个桶」的例子；「命令参数」表里 `-bkt` 改成可选，`-retry` 那一行写明必须同时带 `-bkt`；「输出文件」一节换成设计文档第 6 节的目录结构和 `scan_status.txt` 的三种情况，并说明整批 `run.log` 的内容；加一段「退出码」：全部的桶都是 `ok` 是 0，否则是 1。
- `AGENTS.md`：第 3 节的表加 `batch.go` 一行（逐个桶执行、整批日志、`scan_status.txt`），`main.go` 一行改成「参数解析和检查、调用 `runBatch`」；第 5 节加三条不变量：每个桶的结果在自己的子目录里；`scan_status.txt` 在结果文件关闭之后才写，文件不存在表示这一轮没有扫完；检查桶时没有得到 HTTP 应答就整批停止，得到应答但桶不可用则继续下一个桶。

- [ ] **Step 8: Commit**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool
git add delete_marker_list_tool
git commit -m "feat(list_tool): one run scans every bucket of the config, each into a directory of its own"
```

---

### Task 3: 扫描失败时的结果，以及从头扫描时替换旧结果

**Files:**
- Modify: `delete_marker_list_tool/batch.go`
- Modify: `delete_marker_list_tool/batch_test.go`
- Modify: `delete_marker_list_tool/config.yaml`（`output_dir_timestamp` 的注释）
- Modify: `delete_marker_list_tool/README.md`（「失败处理」一节）
- Modify: `delete_marker_list_tool/AGENTS.md`（第 5 节加一条）

**Interfaces:**
- Consumes: Task 2 的 `runBatch`、`scanBucket`、`statusFailed`。
- Produces:
  - `const deleteMarkersName = "delete_markers.txt"`、`listFailedName = "list_failed.txt"`
  - `func removeFiles(dir string, names ...string) error`
  - `func clearBucketResults(bucketDir string) error`

- [ ] **Step 1: 写失败的测试**

`batch_test.go` 加三个测试：

```go
// Listing requests of a bucket fail: the bucket ends as failed, its
// list_failed.txt names where to go on, the other buckets are not held up,
// and the run ends with an error.
func TestRunBucketWithFailedListingsIsFailed(t *testing.T) {
	for _, listType := range []string{"1", "2"} {
		t.Run("list_type "+listType, func(t *testing.T) {
			f, srv := newFakeS3(t)
			f.fail["bad"] = true
			dir := t.TempDir()
			body := "endpoints:\n  - " + srv.Listener.Addr().String() + "\nscheme: http\n" +
				accountsOf("good", "bad") + "list_type: " + listType + "\nmax_keys: 500\nlist_concurrency: 1\n" +
				"output_dir: " + filepath.Join(dir, "out") + "\noutput_dir_timestamp: false\n"
			cfgPath := filepath.Join(dir, "config.yaml")
			if err := os.WriteFile(cfgPath, []byte(body), 0644); err != nil {
				t.Fatal(err)
			}
			err := run(cfgPath, options{})
			if err == nil || !strings.Contains(err.Error(), "1 of 2 buckets are not ok") {
				t.Fatalf("run = %v, want an error that says one of two buckets is not ok", err)
			}
			bad := filepath.Join(dir, "out", "bad")
			if got := readTestFile(t, filepath.Join(bad, scanStatusName)); got != "failed\n" {
				t.Errorf("scan_status.txt of bad = %q, want \"failed\\n\"", got)
			}
			if got := readTestFile(t, filepath.Join(bad, listFailedName)); got != "\x1f\x1f\n" {
				t.Errorf("list_failed.txt of bad = %q, want one row for the root prefix", got)
			}
			if got := readTestFile(t, filepath.Join(dir, "out", "good", scanStatusName)); got != "ok\n" {
				t.Errorf("scan_status.txt of good = %q, want \"ok\\n\"", got)
			}
			log := readTestFile(t, filepath.Join(dir, "out", "run.log"))
			if want := "bucket=bad failed markers=0 list_failed=1"; !strings.Contains(log, want) {
				t.Errorf("the run.log of the run has no line with %q:\n%s", want, log)
			}
		})
	}
}

// A run that scans a bucket from the top into a directory that already holds
// its results removes them first: one bucket's file holds one scan.
func TestRunFromTheTopReplacesOldResults(t *testing.T) {
	_, srv := newFakeS3(t)
	dir := t.TempDir()
	ab := filepath.Join(dir, "out", "ab")
	writeFile(t, filepath.Join(ab, deleteMarkersName), "old\n")
	writeFile(t, filepath.Join(ab, listFailedName), "\x1f\x1f\n")
	writeFile(t, filepath.Join(ab, scanStatusName), "failed\n")
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), accountsOf("ab"), dir)
	if err := run(cfgPath, options{}); err != nil {
		t.Fatalf("run: %v", err)
	}
	if got, want := readTestFile(t, filepath.Join(ab, deleteMarkersName)), markerRow("ab"); got != want {
		t.Errorf("delete_markers.txt of ab = %q, want only the row of this scan %q", got, want)
	}
	if _, err := os.Stat(filepath.Join(ab, listFailedName)); !os.IsNotExist(err) {
		t.Errorf("the old list_failed.txt of ab is still there: %v", err)
	}
}

// -retry goes on from a file of failed positions: what was scanned before it
// stays in the results.
func TestRunRetryAppendsWithOutDeletingOldResults(t *testing.T) {
	_, srv := newFakeS3(t)
	dir := t.TempDir()
	bucketDir := filepath.Join(dir, "out", "testbucket")
	writeFile(t, filepath.Join(bucketDir, deleteMarkersName), "testbucket\x1fold.txt\x1fdm-old\n")
	writeFile(t, filepath.Join(dir, "retry.txt"), "sub%2F\n")
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), testAccounts, dir)
	if err := run(cfgPath, options{OnlyBucket: "testbucket", RetryPath: filepath.Join(dir, "retry.txt")}); err != nil {
		t.Fatalf("run: %v", err)
	}
	want := "testbucket\x1fold.txt\x1fdm-old\n" + markerRow("testbucket")
	if got := readTestFile(t, filepath.Join(bucketDir, deleteMarkersName)); got != want {
		t.Errorf("delete_markers.txt = %q, want %q", got, want)
	}
}

// writeFile 把 content 写到 path，需要的目录一并建出来。
func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
}
```

- [ ] **Step 2: 跑测试，确认失败**

```bash
/Users/gengyuanzhe/sdk/go1.27.1/bin/go -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/delete_marker_list_tool test . -run 'TestRunBucketWithFailedListingsIsFailed|TestRunFromTheTopReplacesOldResults|TestRunRetryAppendsWithOutDeletingOldResults' -count=1
```

预期：编译失败，报 `undefined: deleteMarkersName`。

- [ ] **Step 3: 实现 `batch.go`**

- `runBatch` 里，在 `resolveEntries` 之前加一步：没有给 `-retry` 时（这个桶要从头扫），先 `clearBucketResults(bucketDir)`，出错就返回。给了一般 `-retry` 时不删。
- `removeFiles` 删除 `dir` 里的这些文件，本来就不存在的跳过，其他错误包上文件名返回。
- `clearBucketResults` 删除 `delete_markers.txt`、`list_failed.txt`、`scan_status.txt` 三个文件。

- [ ] **Step 4: 跑测试，确认通过**

```bash
/Users/gengyuanzhe/sdk/go1.27.1/bin/go -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/delete_marker_list_tool test . -count=1
```

预期：`PASS`。列举返回 500 时 SDK 会重试几次，`TestRunBucketWithFailedListingsIsFailed` 多花几秒是正常的。

- [ ] **Step 5: 改 `config.yaml`、`README.md`、`AGENTS.md`**

- `config.yaml` 里 `output_dir_timestamp` 的注释：`false` 那一段改成「每次运行都从头扫每个桶，桶目录里上一轮的结果文件会先被删掉」。
- `README.md` 的「失败处理」一节：补上三种情况和退出码 —— 检查桶时存储说桶不可用，记为没扫成并继续下一个桶；扫描途中有列举请求失败，记为 `failed`；检查桶时没有得到应答，整批停止。再写明：从头扫描一个桶之前，会删掉它目录里上一轮的 `delete_markers.txt`、`list_failed.txt` 和 `scan_status.txt`；带 `-retry` 的运行不删，补到的结果追加在原来的文件后面。
- `AGENTS.md` 第 5 节加一条：从头扫描之前删除桶目录里上一轮的三个结果文件；`-retry` 是接着扫，不删。

- [ ] **Step 6: Commit**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool
git add delete_marker_list_tool
git commit -m "feat(list_tool): a bucket with failed listings is reported, and a scan from the top replaces old results"
```

---

### Task 4: `-resume-dir` 补扫

**Files:**
- Modify: `delete_marker_list_tool/main.go`
- Modify: `delete_marker_list_tool/batch.go`
- Modify: `delete_marker_list_tool/batch_test.go`（五个新测试，`TestCheckOptions` 加两种组合）
- Modify: `delete_marker_list_tool/README.md`（「命令参数」加 `-resume-dir`，新增「补扫」一节，改「续传工作流」）
- Modify: `delete_marker_list_tool/AGENTS.md`（第 3、5 节）

**Interfaces:**
- Consumes: Task 2 的 `runBatch`、`statusOK`；Task 3 的 `removeFiles`、`clearBucketResults`；现有的 `readRetryEntries`。
- Produces:
  - `options.ResumeDir string`（`-resume-dir`）
  - `func resumeBucket(bucketDir string) (entries []RetryEntry, skip bool, err error)`

- [ ] **Step 1: 写失败的测试**

`batch_test.go` 加五个测试。`TestCheckOptions` 的表里加两行：`{ResumeDir: "d", Prefix: "p/"}` 要报 `-resume-dir and -prefix cannot be used together`，`{ResumeDir: "d", RetryPath: "r.txt"}` 要报 `-resume-dir and -retry cannot be used together`。

```go
// The first round cannot list one bucket. The second round, with -resume-dir,
// lists only that bucket and every bucket ends ok.
func TestRunResumeFinishesWhatTheFirstRoundCouldNot(t *testing.T) {
	f, srv := newFakeS3(t)
	f.fail["ef"] = true
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), twoAccounts, dir)
	out := filepath.Join(dir, "out")
	err := run(cfgPath, options{})
	if err == nil || !strings.Contains(err.Error(), "1 of 4 buckets are not ok; to finish them run again with -resume-dir "+out) {
		t.Fatalf("run = %v, want an error that names the count and the command to finish", err)
	}
	f.mu.Lock()
	delete(f.fail, "ef")
	f.reqs = nil
	f.mu.Unlock()
	if err := run(cfgPath, options{ResumeDir: out}); err != nil {
		t.Fatalf("resume: %v", err)
	}
	var listed []string
	for _, req := range f.requests() {
		if req.List {
			listed = append(listed, req.Bucket)
		}
	}
	if got := strings.Join(listed, ","); got != "ef" {
		t.Errorf("the resumed run listed %s, want only ef", got)
	}
	for _, bkt := range []string{"ab", "cd", "ef", "gh"} {
		if got := readTestFile(t, filepath.Join(out, bkt, scanStatusName)); got != "ok\n" {
			t.Errorf("scan_status.txt of %s = %q, want \"ok\\n\"", bkt, got)
		}
	}
	log := readTestFile(t, filepath.Join(out, "run.log"))
	for _, want := range []string{"bucket=ab skipped", "bucket=ef done markers=1 list_failed=0", "buckets=4 ok=4 not_ok=0"} {
		if !strings.Contains(log, want) {
			t.Errorf("the run.log of the run has no line with %q:\n%s", want, log)
		}
	}
}

// A bucket that ended failed is listed again only from the positions in its
// list_failed.txt. What is found is appended to the results of the first round.
func TestRunResumeContinuesAFailedBucket(t *testing.T) {
	f, srv := newFakeS3(t)
	dir := t.TempDir()
	ef := filepath.Join(dir, "out", "ef")
	writeFile(t, filepath.Join(dir, "out", "run.log"), "")
	writeFile(t, filepath.Join(ef, scanStatusName), "failed\n")
	writeFile(t, filepath.Join(ef, listFailedName), "sub%2F\n")
	writeFile(t, filepath.Join(ef, deleteMarkersName), "ef\x1fold.txt\x1fdm-old\n")
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), accountsOf("ef"), dir)
	if err := run(cfgPath, options{ResumeDir: filepath.Join(dir, "out")}); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if got, want := readTestFile(t, filepath.Join(ef, deleteMarkersName)), "ef\x1fold.txt\x1fdm-old\n"+markerRow("ef"); got != want {
		t.Errorf("delete_markers.txt of ef = %q, want %q", got, want)
	}
	if _, err := os.Stat(filepath.Join(ef, listFailedName)); !os.IsNotExist(err) {
		t.Errorf("list_failed.txt of ef is still there after the positions were scanned: %v", err)
	}
	reqs := f.requests()
	if last := reqs[len(reqs)-1]; !last.List || last.Prefix != "sub/" {
		t.Errorf("the last request was %+v, want the listing of the failed position sub/", last)
	}
}

// A bucket without a scan_status.txt was not finished: it is scanned from the
// top, and what the interrupted round left is removed first. With -bkt only
// that bucket is resumed.
func TestRunResumeRescansABucketThatWasNotFinished(t *testing.T) {
	_, srv := newFakeS3(t)
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "out", "run.log"), "")
	writeFile(t, filepath.Join(dir, "out", "cd", deleteMarkersName), "old\n")
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), accountsOf("cd", "ef"), dir)
	if err := run(cfgPath, options{ResumeDir: filepath.Join(dir, "out"), OnlyBucket: "cd"}); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if got, want := readTestFile(t, filepath.Join(dir, "out", "cd", deleteMarkersName)), markerRow("cd"); got != want {
		t.Errorf("delete_markers.txt of cd = %q, want only the row of this scan %q", got, want)
	}
	if _, err := os.Stat(filepath.Join(dir, "out", "ef")); !os.IsNotExist(err) {
		t.Errorf("ef was resumed although only cd was asked for: %v", err)
	}
}

// A scan_status.txt that is not one of the two words the tool writes, or one
// that says failed while list_failed.txt is gone or holds no position: the
// bucket is scanned from the top like a bucket that was not finished.
func TestRunResumeRescansABucketWithAnUnusableStatus(t *testing.T) {
	cases := []struct {
		name            string
		status          string
		emptyListFailed bool // 再建一个空的 list_failed.txt
	}{
		{"an empty status file", "", false},
		{"another word", "oops\n", false},
		{"failed without list_failed.txt", "failed\n", false},
		{"failed with an empty list_failed.txt", "failed\n", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, srv := newFakeS3(t)
			dir := t.TempDir()
			ab := filepath.Join(dir, "out", "ab")
			writeFile(t, filepath.Join(dir, "out", "run.log"), "")
			writeFile(t, filepath.Join(ab, scanStatusName), c.status)
			if c.emptyListFailed {
				writeFile(t, filepath.Join(ab, listFailedName), "")
			}
			writeFile(t, filepath.Join(ab, deleteMarkersName), "old\n")
			cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), accountsOf("ab"), dir)
			if err := run(cfgPath, options{ResumeDir: filepath.Join(dir, "out")}); err != nil {
				t.Fatalf("resume: %v", err)
			}
			if got, want := readTestFile(t, filepath.Join(ab, deleteMarkersName)), markerRow("ab"); got != want {
				t.Errorf("delete_markers.txt of ab = %q, want only the row of this scan %q", got, want)
			}
		})
	}
}

// -resume-dir names the directory of a run: one that does not exist, or an empty
// directory, is refused before anything is scanned.
func TestRunResumeRejectsADirectoryThatIsNotARun(t *testing.T) {
	_, srv := newFakeS3(t)
	dir := t.TempDir()
	cfgPath := writeBatchConfig(t, srv.Listener.Addr().String(), twoAccounts, dir)
	empty := filepath.Join(dir, "empty")
	if err := os.Mkdir(empty, 0755); err != nil {
		t.Fatal(err)
	}
	cases := []struct{ path, want string }{
		{filepath.Join(dir, "nope"), ": not a directory"},
		{empty, ": not the directory of a run (it has no run.log)"},
	}
	for _, c := range cases {
		err := run(cfgPath, options{ResumeDir: c.path})
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("run with -resume-dir %s = %v, want an error that says %q", c.path, err, c.want)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "out")); !os.IsNotExist(err) {
		t.Errorf("something was written although -resume-dir names no run: %v", err)
	}
}
```

- [ ] **Step 2: 跑测试，确认失败**

```bash
/Users/gengyuanzhe/sdk/go1.27.1/bin/go -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/delete_marker_list_tool test . -run 'TestRunResume|TestCheckOptions' -count=1
```

预期：编译失败，报 `undefined: options.ResumeDir`（或 `opts.ResumeDir undefined`）。

- [ ] **Step 3: 实现 `main.go` 和 `batch.go`**

`main.go`：

- `options` 加 `ResumeDir string`，用 `flag.StringVar` 接 `-resume-dir`。说明文字是 `the directory of a run: finish the buckets in it that are not ok`，让人看出它后面跟的是一次运行的目录。
- `checkOptions` 加两条规则，错误文字和测试里一样。
- `run` 在 `LoadConfig` 之后：`ResumeDir` 非空时，它必须是一个存在的目录，并且里面有 `run.log`，否则按测试里的文字报错；然后把 `cfg.OutputDir` 设成它（补扫不加时间戳）。

`batch.go`：

- `resumeBucket` 读 `bucketDir` 下的 `scan_status.txt`：
  - 内容是 `ok`：返回 `skip = true`。
  - 内容是 `failed`，并且 `list_failed.txt` 存在、大小不是 0：用 `readRetryEntries` 读出位置，删除 `list_failed.txt` 和 `scan_status.txt`，返回这些位置。空文件不能当位置用：`readRetryEntries` 读一个空文件，得到的是「从整个桶的开头扫」。
  - 其他情况（`scan_status.txt` 不存在、读出来不是这两个词、是 `failed` 但没有 `list_failed.txt` 或者它是空文件）：`clearBucketResults` 之后返回 `[]RetryEntry{{Prefix: ""}}`。读文件时出错而且不是文件不存在，返回这个错误。
- `runBatch` 的每个桶：先看是不是补扫。是补扫就调 `resumeBucket`，`skip` 为 true 时写 `bucket=<桶名> skipped`，把这个桶按 `ok` 记入结果，直接下一个桶。`bucket=<桶名> start` 这一行挪到这一步之后，跳过的桶不写它。
- 最后的错误改成 `%d of %d buckets are not ok; to finish them run again with -resume-dir %s`，最后一个参数是 `cfg.OutputDir`。

- [ ] **Step 4: 跑测试，确认通过**

```bash
/Users/gengyuanzhe/sdk/go1.27.1/bin/go -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/delete_marker_list_tool test . -count=1
```

预期：`PASS`。

- [ ] **Step 5: 确认带标签也能编译**

```bash
/Users/gengyuanzhe/sdk/go1.27.1/bin/go -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/delete_marker_list_tool vet -tags integration ./...
```

预期：没有输出。

- [ ] **Step 6: 改 `README.md` 和 `AGENTS.md`**

- `README.md`：「命令参数」表加 `-resume-dir` 一行（不能和 `-prefix`、`-retry` 一起用，可以和 `-bkt` 一起用）；新增「补扫」一节，内容按设计文档第 9 节；「续传工作流」一节改成以补扫为主，`-retry` 作为只补一个桶的办法留在后面，并去掉「设 `output_dir_timestamp: false` 让多轮结果追加到同一个文件」的说法。
- `AGENTS.md`：第 3 节 `batch.go` 那一行加上 `resumeBucket`；第 5 节加两条不变量：补扫时 `scan_status.txt` 是 `ok` 的桶跳过，是 `failed` 的从 `list_failed.txt` 接着扫，其他情况删掉旧结果后从头扫；`scan_status.txt` 的内容只有 `ok` 和 `failed` 两种，别的写法都算没有扫完。

- [ ] **Step 7: Commit**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool
git add delete_marker_list_tool
git commit -m "feat(list_tool): -resume-dir finishes the buckets that are not ok"
```

---

## 收尾

四个任务都做完后：

- [ ] 跑一遍全部测试，并确认带 `integration` 标签能编译（Task 4 的两条命令）。
- [ ] 本地 minio 在运行的话，在它上面走一遍：一份配置写两个桶，运行一次；把其中一个桶的桶名改错再运行，确认它被记为没扫成、另一个桶照常扫完；改回桶名后用 `-resume-dir` 补扫。这一步只能说明工具自己的流程是对的，私有存储上的行为仍然要在私有存储上试。
