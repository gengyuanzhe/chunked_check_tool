# 覆盖式 journal 快照 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 把 `list_type=2` 扫描的 `journal.txt` 从只追加的日志改成覆盖式快照：文件里只有还没做完的目录，续跑时逐行读进队列、不建全量表，整机断电之后续跑也不漏检。

**Architecture:** 一个目录只有三个去处：队列、进度表（已被 worker 取走、没做完）、做完。快照在队列锁内把队列和进度表写进临时文件，刷结果文件并 fsync 之后改名覆盖 `journal.txt`。取出和登记在 `Queue.Pop` 的回调里同一步完成；一页的子目录先入队、再登记这一页。续跑逐行读文件：`discovered`/`cursor` 行进队列，`listed` 行进列举器的一张小表，重列到这些页时不再入队子目录。

**Tech Stack:** Go 1.27，标准库（sync、sync/atomic、bufio、os、log）；复用测试里已有的 `scriptedS3`、`perPrefixCountingS3`、`assertFileContent`、`md5Hex`。

**Spec:** `chunked_check_tool/docs/superpowers/specs/2026-11-28-overwrite-journal-snapshot-design.md`（已确认）。先读 spec，重点 §5.2、§5.3、§5.5、§5.6、§5.7、§6。

## Global Constraints

- 直接在 `main` 上提交，不开分支，不 push。每个任务一个提交，提交信息用英文，写清为什么改、改了什么、怎么验证的。
- 所有命令在 `chunked_check_tool/`（包目录）下执行，go 用绝对路径：
  - 单个测试：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run '<Name>' -count=1 .`
  - 全量带竞态检测：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race ./...`
- 本计划碰到的文件现在都是 gofmt 干净的（2026-11-28 核对过），改完也要干净：`/Users/gengyuanzhe/sdk/go1.27.1/bin/gofmt -l <改过的 .go 文件>` 不输出任何文件名。`checker_test.go`、`resume_list.go`、`s3client.go`、`s3client_v1_test.go`、`stats.go` 有历史格式偏差，本计划不碰它们。
- TDD：每个任务先写失败的测试，看到它按预期的方式失败，再写实现。
- 正确性底线（spec §2）：任何出错、竞态、被杀、断电，恢复后只能多做，不能漏检；续跑不能把子目录列两遍。
- 不做旧格式兼容：带 `done` 行的文件续跑时报错，不加迁移代码。
- `Lister`、`Checker` 挂 journal 继续用 setter（`SetJournal`），不改构造函数签名。
- 接口变更（`Queue.Pop`、`StartJournalCheckpoints`、`seedFromJournal`、`Output.FlushAndWait` 改名）记进 ledger（`.superpowers/sdd/2026-11-28-overwrite-journal-snapshot/`，已 gitignore）和提交信息。
- 临时的端到端脚本放 `/tmp`，不进仓库。跑真实二进制时 `output_dir` 和工作目录都必须指向临时目录。
- 文档（`AGENTS.md`、`README.md`、`config.yaml` 里的注释）用平实的中文；代码注释和现有代码一样用英文，只在「为什么」不明显时写。

## Review Focus

spec 隐含、但容易漏测的五种情况。每条都已钉进所属任务的测试：

1. **快照写到一半磁盘满**：上一份必须原样保留，扫描继续 → Task 4 `TestWriteJournalSnapshotFailureKeepsOldFile`、`TestRunJournalCheckpointsTicksAndWritesFinalSnapshot`。
2. **`output_dir_timestamp=false`，续跑要读的就是本轮要写的那个文件，而它是坏的**：必须什么都不扫、不覆盖它 → Task 6 `TestRunResumeJournalBadFileScansNothingAndKeepsTheFile`。
3. **游标那一页在被杀前还没列过**：快照里没有它的 `listed` 行，续跑必须照常把它的子目录入队，不能跳过 → Task 5 `TestListerEnqueuesSubPrefixesOfAnUnlistedPage`。
4. **上次被杀留下半个 `journal.txt.tmp`**：下一次快照必须覆盖它，正常运行结束时磁盘上没有它 → Task 4 `TestWriteJournalSnapshotReplacesPreviousFile`、Task 6 `TestRunMode2CompletedScanLeavesAnEmptyJournal`。
5. **快照锁住队列期间有 worker 要打进度行**：`Queue.Len()` 不能被卡住 → Task 1 `TestQueueLenDoesNotTakeTheLock`。

---

### Task 0: 提交设计文档和计划

**Files:**
- Add: `chunked_check_tool/docs/superpowers/specs/2026-11-28-overwrite-journal-snapshot-design.md`（现在未跟踪）
- Add: `chunked_check_tool/docs/superpowers/plans/2026-11-28-overwrite-journal-snapshot.md`（本文件）

- [ ] **Step 1: 确认工作区只有这两个未跟踪的文件**

Run: `git -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool status --short`
Expected: 只有两行 `??`，是上面两个文件。

- [ ] **Step 2: 提交**

```bash
git -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool add chunked_check_tool/docs/superpowers/specs/2026-11-28-overwrite-journal-snapshot-design.md chunked_check_tool/docs/superpowers/plans/2026-11-28-overwrite-journal-snapshot.md
git -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool commit -m "docs(journal): design and plan for the overwrite-style snapshot"
```

---

### Task 1: Queue：Pop 回调、不加锁的 Len、锁内读取

快照要在队列锁里读队列；目录离开队列和登记进进度表必须是同一步；进度行读队列长度时不能被快照卡住。三件事都在 `Queue` 上，先做。

**Files:**
- Modify: `queue.go`
- Modify: `lister.go:103`（`Pop()` 调用点）
- Test: `queue_test.go`

**Interfaces:**
- Produces（Task 3、Task 4 依赖）:
  - `func (q *Queue) Pop(onPop func(item string)) (string, bool)`：`onPop` 在队列锁内、条目已经离开队列之后被调用；传 `nil` 合法。
  - `func (q *Queue) Len() int`：读一个在锁内维护的原子计数器，不拿队列的锁。
  - `func (q *Queue) snapshot(fn func(items []string) error) error`：拿着队列的锁调用 `fn`，把当前的条目切片交给它；`fn` 不能修改切片，也不能在返回后继续引用它。

- [ ] **Step 1: 写失败的测试**（加到 `queue_test.go`）

```go
// TestQueuePopCallbackSeesItemAlreadyRemoved — the callback runs under the
// queue lock after the item left the queue: anything it registers is in
// place before another goroutine can take the next item or write a snapshot.
func TestQueuePopCallbackSeesItemAlreadyRemoved(t *testing.T) {
	q := NewQueue()
	q.Push("a")
	q.Push("b")
	var got []string
	var left []int
	pop := func() {
		_, ok := q.Pop(func(item string) {
			got = append(got, item)
			left = append(left, len(q.items)) // under q.mu: a direct read is safe
		})
		if !ok {
			t.Fatal("Pop returned ok=false on a non-empty queue")
		}
	}
	pop()
	pop()
	if len(got) != 2 || got[0] != "a" || got[1] != "b" || len(left) != 2 || left[0] != 1 || left[1] != 0 {
		t.Errorf("callback saw %v with %v items left, want [a b] with [1 0]", got, left)
	}
	q.Close()
	if _, ok := q.Pop(func(string) { t.Error("callback called on a closed, empty queue") }); ok {
		t.Error("Pop returned ok=true on a closed, empty queue")
	}
}

// TestQueueLenDoesNotTakeTheLock — a snapshot holds the queue lock for the
// time it takes to write the file. Progress lines read Len() from the worker
// goroutines, so Len() must not wait for that lock.
func TestQueueLenDoesNotTakeTheLock(t *testing.T) {
	q := NewQueue()
	for _, s := range []string{"a", "b", "c"} {
		q.Push(s)
	}
	q.mu.Lock()
	got := make(chan int, 1)
	go func() { got <- q.Len() }()
	select {
	case n := <-got:
		if n != 3 {
			t.Errorf("Len = %d, want 3", n)
		}
	case <-time.After(time.Second):
		t.Fatal("Len blocked while the queue lock was held")
	}
	q.mu.Unlock()
}

// TestQueueSnapshotHoldsTheLock — nothing is taken or added while snapshot's
// callback runs, and the queue works normally again afterwards.
func TestQueueSnapshotHoldsTheLock(t *testing.T) {
	q := NewQueue()
	q.Push("a")
	q.Push("b")
	popped := make(chan string, 1)
	err := q.snapshot(func(items []string) error {
		if len(items) != 2 || items[0] != "a" || items[1] != "b" {
			t.Errorf("snapshot saw %v, want [a b]", items)
		}
		go func() {
			s, _ := q.Pop(nil)
			popped <- s
		}()
		select {
		case s := <-popped:
			t.Fatalf("Pop returned %q while snapshot held the lock", s)
		case <-time.After(20 * time.Millisecond):
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case s := <-popped:
		if s != "a" {
			t.Errorf("Pop after snapshot = %q, want a", s)
		}
	case <-time.After(time.Second):
		t.Fatal("Pop still blocked after snapshot returned")
	}
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run 'TestQueuePopCallback|TestQueueLen|TestQueueSnapshot' -count=1 .`
Expected: 编译失败（`q.Pop` 不接受参数，`q.snapshot` 未定义）。

- [ ] **Step 3: 改 `queue.go`**

按 Interfaces 实现。`Queue` 加一个字段 `n atomic.Int64`，在锁内维护：`Push` 真正放入时加 1，`Pop` 取到条目时减 1，`Len` 返回 `int(q.n.Load())`。

- [ ] **Step 4: 改现有的调用点，让包能编译**

- `lister.go` 的 `Run`：`l.queue.Pop()` 改成 `l.queue.Pop(nil)`（Task 3 换成真正的回调）。
- `queue_test.go` 里其余的 `q.Pop()` 改成 `q.Pop(nil)`。
- `journal_test.go` 的 `TestJournalResumeKeepsAFinishedSubprefixDone` 里的 `l.queue.Pop()` 改成 `l.queue.Pop(nil)`（这个测试在 Task 4 删除）。

- [ ] **Step 5: 跑测试确认通过**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -count=1 .`
Expected: PASS（`ok chunked_check_tool`）。gofmt 检查 `queue.go`、`lister.go`、`queue_test.go`、`journal_test.go` 不输出文件名。

- [ ] **Step 6: 提交**

```bash
git -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool add chunked_check_tool/queue.go chunked_check_tool/queue_test.go chunked_check_tool/lister.go chunked_check_tool/journal_test.go
git -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool commit -m "feat(queue): Pop takes a callback that runs under the lock, Len no longer locks" -m "The journal is about to become a snapshot written while the queue lock is held. That needs three things from the queue. Pop gets a callback that runs under the lock after the item has left, so the lister can register the taken prefix in the same step (no gap in which a prefix is neither queued nor tracked). snapshot runs a function with the lock held and hands it the items, without copying them. Len reads an atomic counter instead of the lock, because progress lines call it from worker goroutines and must not wait for a snapshot that takes seconds." -m "Callers pass nil for now; the lister gets the real callback in a follow-up change."
```

---

### Task 2: Output：刷结果文件时 fsync

快照依赖结果文件真的在盘上（spec §5.5）。现在的 `FlushAndWait` 只把缓冲交给操作系统，不保证写进了磁盘。改成刷完之后对每个打开的结果文件 fsync，并把出错返回给调用方。

**Files:**
- Modify: `output.go`（`flushCtrl`、两个 writer goroutine 的 flush 分支、`FlushAndWait`）
- Modify: `journal.go:410-418`（旧 checkpoint 闭包里的调用，一行）
- Test: `output_test.go`

**Interfaces:**
- Produces（Task 4 依赖）:
  - `func (o *Output) FlushAndSync() error`：取代 `FlushAndWait`。排空每条输出通道、刷 bufio、对每个已打开的结果 `.txt` 文件 fsync，返回遇到的第一个错误（带上文件名）。
  - `Output` 增加字段 `syncFile func(*os.File) error`：`nil` 表示 `(*os.File).Sync`。writer goroutine 在处理 flush 请求时才读它，测试用它观察哪些文件被 fsync。
- `.log` 文件不 fsync：它们是诊断信息，快照不依赖它们。

- [ ] **Step 1: 写失败的测试**（加到 `output_test.go`）

```go
// TestOutputFlushAndSyncWritesAndSyncsResultFiles — every result file that
// has been written to is on disk, not just in a bufio buffer or the page
// cache, by the time FlushAndSync returns. The journal snapshot relies on it.
func TestOutputFlushAndSyncWritesAndSyncsResultFiles(t *testing.T) {
	dir := t.TempDir()
	o, err := NewOutput(&Config{OutputDir: dir, IsCheck: true, IsSuccessLog: true}, "bkt", FileInputNone)
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	var mu sync.Mutex
	var synced []string
	o.syncFile = func(f *os.File) error {
		mu.Lock()
		defer mu.Unlock()
		synced = append(synced, f.Name())
		return nil
	}
	o.WriteCheckFailed("k1")
	o.WriteSuccess("", "k2")
	if err := o.FlushAndSync(); err != nil {
		t.Fatalf("FlushAndSync: %v", err)
	}
	assertFileContent(t, dir, "check_failed.txt", "bkt\x1fk1\n")
	assertFileContent(t, dir, filepath.Join("_unknown", "ok_objects.txt"), "bkt\x1fk2\n")
	for _, want := range []string{"list_failed.txt", "parse_failed.txt", "check_failed.txt", filepath.Join("_unknown", "ok_objects.txt")} {
		if !containsString(synced, filepath.Join(dir, want)) {
			t.Errorf("%s was not fsynced; synced = %v", want, synced)
		}
	}
}

// TestOutputFlushAndSyncReturnsSyncError — a failed fsync must reach the
// caller: the journal treats it as a failed snapshot and keeps the old one.
func TestOutputFlushAndSyncReturnsSyncError(t *testing.T) {
	dir := t.TempDir()
	o, err := NewOutput(&Config{OutputDir: dir, IsCheck: true}, "bkt", FileInputNone)
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	o.syncFile = func(f *os.File) error {
		if strings.HasSuffix(f.Name(), "check_failed.txt") {
			return errors.New("disk on fire")
		}
		return nil
	}
	o.WriteCheckFailed("k1")
	if err := o.FlushAndSync(); err == nil || !strings.Contains(err.Error(), "disk on fire") {
		t.Errorf("FlushAndSync error = %v, want one containing %q", err, "disk on fire")
	}
}
```

`output_test.go` 需要的 import 以编译器为准（预计新增 `errors`、`os`、`path/filepath`、`strings`、`sync`）。

- [ ] **Step 2: 跑测试确认失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run 'TestOutputFlushAndSync' -count=1 .`
Expected: 编译失败（`o.FlushAndSync` 未定义）。

- [ ] **Step 3: 改 `output.go`**

- `flushCtrl.req` 的类型从 `chan chan struct{}` 改成 `chan chan error`。
- 两个 writer goroutine 的 flush 分支：排空通道、刷 bufio，然后对每个已打开的文件调用 `o.sync(f)`，把第一个错误（没有就是 `nil`）发回 reply 通道。
- `FlushAndWait` 改名为 `FlushAndSync`，返回 `error`。
- 加方法 `func (o *Output) sync(f *os.File) error`：`o.syncFile` 非 `nil` 就用它，否则 `f.Sync()`。
- 注释里「no fsync」的说法（`outputFlushInterval` 上方）改成：周期 flush 防进程被杀；防整机断电靠快照时的 `FlushAndSync`。

- [ ] **Step 4: 改 `journal.go` 里唯一的调用方**

`runJournalCheckpoints` 的 `checkpoint` 闭包里：

```go
if err := out.FlushAndSync(); err != nil {
	log.Printf("journal: flush results: %v", err)
	return
}
```

（这个闭包在 Task 4 整个重写。）

- [ ] **Step 5: 跑测试确认通过**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -count=1 .`
Expected: PASS。gofmt 检查 `output.go`、`journal.go`、`output_test.go` 不输出文件名。

- [ ] **Step 6: 提交**

```bash
git -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool add chunked_check_tool/output.go chunked_check_tool/output_test.go chunked_check_tool/journal.go
git -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool commit -m "feat(output): FlushAndSync fsyncs every result file" -m "The journal snapshot claims pages whose result rows must already be on disk. A flush only hands the rows to the operating system; if the machine crashes they may never reach the disk, and resuming from that snapshot would skip objects for good. FlushAndSync drains the channels and then fsyncs every open result file, and a failed fsync is returned instead of being dropped. The .log files are diagnostics and stay unsynced." -m "Verification: two new output tests watch which files get fsynced and that a sync error is returned; go test -count=1 . passes."
```

---

### Task 3: Lister：取出即登记，子目录先入队再登记这一页

两条正确性规则（spec §5.2、§5.3），先于快照落地。它们对现在的只追加写法也是加强，所以可以单独提交。

**Files:**
- Modify: `journal.go`（加 `StartPrefix`）
- Modify: `lister.go`（`Run`、`processPrefix`）
- Test: `journal_test.go`

**Interfaces:**
- Produces（Task 4 依赖）:
  - `func (t *JournalTracker) StartPrefix(prefix, token string)`：记下「一个 worker 取走了 `prefix`，从 `token` 开始列（空串表示从头）」。本任务里实现为在锁内 `t.stateFor(prefix).baseToken = token`。
  - `func splitQueueItem(item string) (prefix, token string)`：拆队列里的值 `prefix` 或 `prefix\x00token`。
  - `func (l *Lister) onStart(item string)`：`Queue.Pop` 的回调，journal 没开时什么都不做。

- [ ] **Step 1: 写失败的测试**（加到 `journal_test.go`）

先加两个测试辅助：

```go
// newJournaledLister returns a Mode 2 lister wired to a fresh tracker.
func newJournaledLister(t *testing.T) (*Lister, *JournalTracker) {
	t.Helper()
	cfg := &Config{OutputDir: t.TempDir(), ListType: 2, IsCheck: true}
	out, err := NewOutput(cfg, "test-bkt", FileInputNone)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { out.Close() })
	tr := NewJournalTracker()
	l := NewLister(NewQueue(), out, NewStats(), cfg)
	l.SetJournal(tr)
	return l, tr
}

// blockingListS3 signals when ListPage is entered and holds the call until
// release is closed, then answers from the wrapped scriptedS3.
type blockingListS3 struct {
	*scriptedS3
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingListS3) ListPage(ctx context.Context, prefix, startAfter, continuationToken string, delim bool, maxKeys int) ([]ObjectInfo, []string, string, error) {
	b.once.Do(func() { close(b.entered) })
	<-b.release
	return b.scriptedS3.ListPage(ctx, prefix, startAfter, continuationToken, delim, maxKeys)
}
```

测试：

```go
// TestListerRegistersPrefixWhenPopped — the prefix is in the tracker from the
// moment it leaves the queue, before its first LIST returns. Until then it is
// in neither place, and a snapshot taken in that gap would lose it.
func TestListerRegistersPrefixWhenPopped(t *testing.T) {
	l, tr := newJournaledLister(t)
	fake := &blockingListS3{
		scriptedS3: &scriptedS3{pages: map[string][]pageResult{"root/": {{nextToken: ""}}}},
		entered:   make(chan struct{}),
		release:   make(chan struct{}),
	}
	l.queue.Push("root/\x00tok0")
	l.inflight.Add(1)
	objCh := make(chan VerifyTask, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	go l.Run(&wg, objCh, 0, fake, nil)
	select {
	case <-fake.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("ListPage was never called")
	}
	if c := findCursor(tr.Snapshot(), "root/"); c == nil || c.Token != "tok0" {
		t.Errorf("root/ is not in the tracker while its first LIST is in flight (snapshot: %+v)", tr.Snapshot())
	}
	close(fake.release)
	wg.Wait()
	close(objCh)
}

// TestListerEnqueuesSubPrefixesBeforeRegisteringPage — the objects' channel
// is never read, so the page's object push blocks. By then the page is
// registered, so its sub-prefixes must already be queued: a snapshot records
// a registered page as listed, and resume then skips those sub-prefixes.
func TestListerEnqueuesSubPrefixesBeforeRegisteringPage(t *testing.T) {
	l, tr := newJournaledLister(t)
	const normal = "0123456789abcdef0123456789abcdef"
	fake := &scriptedS3{pages: map[string][]pageResult{
		"root/": {{objs: []ObjectInfo{{Key: "root/a", ETag: normal}}, prefixes: []string{"root/sub/"}, nextToken: "tok2"}},
	}}
	objCh := make(chan VerifyTask) // unbuffered, never read: the object push blocks
	done := make(chan struct{})
	go func() {
		defer close(done)
		l.processPrefix("root/", "", objCh, fake, nil)
	}()
	deadline := time.Now().Add(2 * time.Second)
	for tr.trackedPrefixes() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the page was never registered")
		}
		time.Sleep(time.Millisecond)
	}
	if items := queueItems(l.queue); !containsString(items, "root/sub/") {
		t.Errorf("the page is registered but its sub-prefix is not queued; queue = %v", items)
	}
	<-objCh
	<-done
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run 'TestListerRegistersPrefixWhenPopped|TestListerEnqueuesSubPrefixesBeforeRegisteringPage' -count=1 .`
Expected: 两个都 FAIL，信息分别是 `root/ is not in the tracker while its first LIST is in flight` 和 `the page is registered but its sub-prefix is not queued`。

- [ ] **Step 3: 改 `journal.go`**

按 Interfaces 加 `StartPrefix`。

- [ ] **Step 4: 改 `lister.go`**

- `Run`：`l.queue.Pop(nil)` 改成 `l.queue.Pop(l.onStart)`；原来手工按 `\x00` 切分的几行换成 `prefix, initialToken := splitQueueItem(item)`。
- 加 `splitQueueItem`、`onStart`。
- `processPrefix`：把「子目录入队」那段（`inflight.Add(1)` 加 `Push`）挪到 `RegisterPage` 之前。顺序变成：LIST 返回 → 子目录入队 → `RegisterPage` 和 `AddDiscovered` → 推对象。更新那段解释顺序的注释。

- [ ] **Step 5: 跑测试确认通过**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -count=1 .`
Expected: PASS。gofmt 检查 `journal.go`、`lister.go`、`journal_test.go` 不输出文件名。

- [ ] **Step 6: 提交**

```bash
git -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool add chunked_check_tool/journal.go chunked_check_tool/lister.go chunked_check_tool/journal_test.go
git -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool commit -m "fix(lister): a taken prefix is tracked at once, sub-prefixes are queued before their page is registered" -m "Between taking a prefix out of the queue and registering its first page there was a gap in which the prefix was neither queued nor tracked; a journal snapshot taken there would drop it and everything under it. Pop now takes a callback that registers the prefix before the queue lock is released. A page's sub-prefixes are also queued before the page is registered (they used to go in after the objects): a page with no objects counts as complete the moment it is registered, so queueing them after was not enough." -m "Both orders are pinned by tests: one blocks the first LIST and checks the tracker, the other blocks the object push and checks the queue. go test -count=1 . passes."
```

---

### Task 4: journal.txt 改成完整快照

这是核心任务。`journal.txt` 从「只追加的事件」变成「此刻所有没做完的目录」：队列里的每个目录一行，进度表里每个在途目录一行、后面跟它的 `listed` 行。每次快照写临时文件、fsync、改名覆盖。做完的目录立刻离开进度表。

这一步只能整体提交：进度表的形状一变，写文件、列举器、`main` 的接线必须一起变，否则包编译不过或者规则不成立。续跑这一侧先保持最小改动（仍然全量读进一张表），Task 5 再换成逐行读。

**Files:**
- Modify: `journal.go`（行格式、进度表、快照写入、checkpoint 循环；`ReplayJournal` 只做两处最小改动）
- Modify: `lister.go`（`Seed`、`SeedWithToken` 去掉 `RecordSeed`；`processPrefix` 去掉 `AddDiscovered`）
- Modify: `main.go:244-257`、`main.go:408-412`（快照循环挪到种子之后；删掉 `CheckpointNow`）
- Modify: `journal_test.go`
- Create: `journal_checkpoint_test.go`

**Interfaces:**
- Produces（Task 5、Task 6 依赖）:
  - `journalEventListed`（取代 `journalEventDone`）。`parseJournalLine`、`formatJournalEvent` 签名不变：`listed` 行的字段形状和 `cursor` 一样。`done` 成为未知动词，解析报错。
  - `func (t *JournalTracker) StartPrefix(prefix, token string)`、`RegisterPage`、`Terminal`、`MarkPaginationDone`：签名不变。
  - `func (t *JournalTracker) Snapshot() journalSnapshot`，新的形状：

    ```go
    type journalSnapshot struct {
    	InFlight []journalInFlight // sorted by Prefix
    }
    type journalInFlight struct {
    	Prefix string
    	Token  string   // where listing resumes; "" = from the top
    	Listed []string // start tokens of the listed pages that are not complete, in page order; nil when none
    }
    ```

  - `type resultFlusher interface{ FlushAndSync() error }`
  - `func writeJournalSnapshot(journalPath string, q *Queue, tr *JournalTracker, out resultFlusher) error`
  - `func runJournalCheckpoints(ctx context.Context, q *Queue, tr *JournalTracker, out resultFlusher, journalPath string, interval time.Duration)`：启动时先同步写一份，之后每 `interval` 一份，ctx 取消时再写一份。
  - `func StartJournalCheckpoints(q *Queue, tr *JournalTracker, out *Output, journalPath string, interval time.Duration) *JournalRunner`：在调用的 goroutine 里写完第一份才返回，然后启动循环。`JournalRunner` 只剩 `Stop()`。
  - 测试钩子（包级变量，和 `outputFlushInterval` 同一个先例）：`var journalFileSync = func(f *os.File) error { return f.Sync() }`、`var journalDirSync = func(dir string) error { /* 打开目录、Sync、关闭 */ }`。
- 删除：`journalEventDone`、`journalState.Done`、`RecordSeed`、`AddDiscovered`、`Commit`、`pendingDiscovered`、`journalAppendFile`、`appendJournalBatch`、`JournalRunner.trigger`、`CheckpointNow`。

**要实现的规则**（spec §5.3 到 §5.6）:

- 进度表 `states` 只放「已取出、没做完」的目录。目录做完（翻页结束且每页都完成）时立刻从 `states` 删除：`Terminal` 和 `MarkPaginationDone` 里各判断一次。LIST 失败的目录没有 `MarkPaginationDone`，留在表里。
- 第 n 页的起始 token：n 为 0 时是 `StartPrefix` 给的 token，否则是第 n−1 页返回的下一页 token（现成的 `nextTokens[n-1]`）。
- `Snapshot()` 对每个在途目录给出 `continuation()` 和 `position+1 .. maxSeq` 各页的起始 token，按 `Prefix` 排序；没有已列未完的页时 `Listed` 是 `nil`。
- `writeJournalSnapshot`（顺序就是 spec §5.5，全程在 `q.snapshot` 的回调里）：
  1. 锁外打开 `journalPath + ".tmp"`（`O_CREATE|O_WRONLY|O_TRUNC`）。
  2. 进 `q.snapshot`：`tr.Snapshot()` → `out.FlushAndSync()` → 写文件 → `journalFileSync(f)` → `os.Rename(tmp, journalPath)`。
  3. 文件内容：队列里的条目按顺序各一行（没有 `\x00` 或者 token 为空是 `discovered`，否则是带 token 的 `cursor`）；然后每个在途目录一行（`Token` 为空是 `discovered`，否则是 `cursor`），紧跟它每个 `Listed` token 一行 `listed`。
  4. 回调返回后 `f.Close()`。回调出错时删掉临时文件（如果还在）并返回错误。
  5. 改名成功后调用 `journalDirSync(filepath.Dir(journalPath))`；它出错只打日志 `journal: fsync directory %s: %v (the snapshot is in place)`，不算快照失败。
- 成功时打一行日志：`journal: snapshot %s: queued=%d in_flight=%d bytes=%d took=%s`（字节数是写入的行字节数，耗时取整到毫秒）。失败时循环打：`journal: snapshot %s: %v (the previous snapshot is kept)`。
- 临时这一步的续跑侧（Task 5 整个替换）：`applyJournalEvent` 去掉 `done` 分支；`ReplayJournal` 遇到末行没有换行符时返回错误 `journal %q ends with a torn line`，不再丢弃；`seedFromJournal` 去掉「done 跳过」分支。其余不动，`Lister.resumed` 这张全量表留到 Task 5。

- [ ] **Step 1: 写失败的测试（行格式和进度表）**（改 `journal_test.go`）

新加：

```go
func TestParseJournalLineListed(t *testing.T) {
	ev, err := parseJournalLine("listed\x1fa%7Cb\x1fTOKEN")
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if ev.Kind != journalEventListed || ev.Prefix != "a|b" || ev.Token != "TOKEN" {
		t.Errorf("listed line = (%v, %q, %q), want (listed, 'a|b', 'TOKEN')", ev.Kind, ev.Prefix, ev.Token)
	}
	ev, err = parseJournalLine("listed\x1f\x1f") // the root prefix, page 1: no start token
	if err != nil || ev.Prefix != "" || ev.Token != "" {
		t.Errorf("listed with empty fields = (%q, %q, %v), want both empty", ev.Prefix, ev.Token, err)
	}
}

// TestParseJournalLineRejectsDone — "done" belongs to the old append-only
// format. A file that carries it is not a snapshot: resuming it must fail
// instead of scanning some unknown part of the bucket.
func TestParseJournalLineRejectsDone(t *testing.T) {
	if _, err := parseJournalLine("done\x1fp"); err == nil {
		t.Error("parsing a done line returned nil error, want an error")
	}
}

// findInFlight returns the snapshot's row for prefix, or nil.
func findInFlight(snap journalSnapshot, prefix string) *journalInFlight {
	for i := range snap.InFlight {
		if snap.InFlight[i].Prefix == prefix {
			return &snap.InFlight[i]
		}
	}
	return nil
}

// TestTrackerHoldsOnlyTakenUnfinishedPrefixes — a finished prefix leaves the
// tracker at once; nothing is kept until some later commit.
func TestTrackerHoldsOnlyTakenUnfinishedPrefixes(t *testing.T) {
	tr := NewJournalTracker()
	tr.StartPrefix("p", "")
	tr.RegisterPage("p", 1, "")
	if n := tr.trackedPrefixes(); n != 1 {
		t.Fatalf("tracked = %d, want 1", n)
	}
	tr.Terminal("p", 0)
	if n := tr.trackedPrefixes(); n != 1 {
		t.Errorf("tracked = %d after the page completed, want 1 (the listing has not ended)", n)
	}
	tr.MarkPaginationDone("p")
	if n := tr.trackedPrefixes(); n != 0 {
		t.Errorf("tracked = %d after the prefix finished, want 0", n)
	}
	if n := len(tr.Snapshot().InFlight); n != 0 {
		t.Errorf("a finished prefix is still in the snapshot: %+v", tr.Snapshot().InFlight)
	}
}

// TestTrackerKeepsPrefixWhoseListingFailed — a LIST error ends the worker's
// listing before MarkPaginationDone. The prefix is not finished, so every
// snapshot keeps it and a resume lists it again.
func TestTrackerKeepsPrefixWhoseListingFailed(t *testing.T) {
	tr := NewJournalTracker()
	tr.StartPrefix("p", "")
	tr.RegisterPage("p", 1, "T1")
	tr.Terminal("p", 0)
	e := findInFlight(tr.Snapshot(), "p")
	want := journalInFlight{Prefix: "p", Token: "T1"}
	if e == nil || !reflect.DeepEqual(*e, want) {
		t.Errorf("row = %+v, want %+v", e, want)
	}
}

// TestTrackerListedPagesFollowTheCursor — the row carries the start token of
// every listed page that is not complete, in page order. Pages the cursor
// has passed are complete and left out.
func TestTrackerListedPagesFollowTheCursor(t *testing.T) {
	tr := NewJournalTracker()
	tr.StartPrefix("c/", "")
	tr.RegisterPage("c/", 0, "T1") // page 0 has no objects: complete at once
	tr.RegisterPage("c/", 1, "T2") // page 1 starts at T1
	tr.RegisterPage("c/", 1, "T3") // page 2 starts at T2
	want := journalInFlight{Prefix: "c/", Token: "T1", Listed: []string{"T1", "T2"}}
	if e := findInFlight(tr.Snapshot(), "c/"); e == nil || !reflect.DeepEqual(*e, want) {
		t.Errorf("row = %+v, want %+v", e, want)
	}
	tr.Terminal("c/", 1) // page 1 completes
	want = journalInFlight{Prefix: "c/", Token: "T2", Listed: []string{"T2"}}
	if e := findInFlight(tr.Snapshot(), "c/"); e == nil || !reflect.DeepEqual(*e, want) {
		t.Errorf("row after page 1 completed = %+v, want %+v", e, want)
	}
}

// TestTrackerPageStartsWithTheStartToken — a prefix taken with a token
// lists its first page from that token.
func TestTrackerPageStartsWithTheStartToken(t *testing.T) {
	tr := NewJournalTracker()
	tr.StartPrefix("p", "S")
	tr.RegisterPage("p", 1, "T1")
	want := journalInFlight{Prefix: "p", Token: "S", Listed: []string{"S"}}
	if e := findInFlight(tr.Snapshot(), "p"); e == nil || !reflect.DeepEqual(*e, want) {
		t.Errorf("row = %+v, want %+v", e, want)
	}
}
```

- [ ] **Step 2: 写失败的测试（快照写入和循环）**（新文件 `journal_checkpoint_test.go`）

测试辅助：

```go
// startJournalLoop runs the checkpoint loop for q and tr in dir, ticking
// every interval. Call stop before the test ends; the Output it builds is
// closed by t.Cleanup afterwards.
func startJournalLoop(t *testing.T, dir string, q *Queue, tr *JournalTracker, interval time.Duration) (path string, o *Output, stop func()) {
	t.Helper()
	o, err := NewOutput(&Config{OutputDir: dir, IsCheck: true}, "test-bkt", FileInputNone)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { o.Close() })
	path = filepath.Join(dir, "journal.txt")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		runJournalCheckpoints(ctx, q, tr, o, path, interval)
		close(done)
	}()
	return path, o, func() {
		cancel()
		<-done
	}
}

// noopFlusher stands in for the result files when only the journal file is
// under test.
type noopFlusher struct{}

func (noopFlusher) FlushAndSync() error { return nil }

// waitJournalContent polls until the journal file contains want.
func waitJournalContent(t *testing.T, path, want string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		data, err := os.ReadFile(path)
		if err == nil && strings.Contains(string(data), want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("journal %s never contained %q: %q (err=%v)", path, want, data, err)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// flushOrderSpy stands in for the result files and remembers whether the
// journal still held its previous content when it was asked to flush.
type flushOrderSpy struct {
	journalPath string
	oldIntact   bool
	err         error
}

func (s *flushOrderSpy) FlushAndSync() error {
	data, err := os.ReadFile(s.journalPath)
	s.oldIntact = err == nil && string(data) == "discovered\x1fold%2F\n"
	return s.err
}
```

测试：

```go
func TestWriteJournalSnapshotWritesQueueRows(t *testing.T) {
	dir := t.TempDir()
	q := NewQueue()
	for _, s := range []string{"a/", "b/", "c/\x00tok"} {
		q.Push(s)
	}
	if err := writeJournalSnapshot(filepath.Join(dir, "journal.txt"), q, NewJournalTracker(), noopFlusher{}); err != nil {
		t.Fatal(err)
	}
	assertFileContent(t, dir, "journal.txt", "discovered\x1fa%2F\ndiscovered\x1fb%2F\ncursor\x1fc%2F\x1ftok\n")
}

// TestWriteJournalSnapshotWritesInFlightRows — each taken, unfinished prefix
// gets one row saying where listing resumes, followed by one listed row per
// page that was listed but is not complete.
func TestWriteJournalSnapshotWritesInFlightRows(t *testing.T) {
	dir := t.TempDir()
	tr := NewJournalTracker()
	tr.StartPrefix("a/", "S") // taken, no page complete
	tr.StartPrefix("c/", "")
	tr.RegisterPage("c/", 0, "T1")
	tr.RegisterPage("c/", 1, "T2")
	tr.RegisterPage("c/", 1, "T3")
	if err := writeJournalSnapshot(filepath.Join(dir, "journal.txt"), NewQueue(), tr, noopFlusher{}); err != nil {
		t.Fatal(err)
	}
	assertFileContent(t, dir, "journal.txt",
		"cursor\x1fa%2F\x1fS\ncursor\x1fc%2F\x1fT1\nlisted\x1fc%2F\x1fT1\nlisted\x1fc%2F\x1fT2\n")
}

// TestWriteJournalSnapshotReplacesPreviousFile — the new snapshot replaces
// the old one as a whole and no temp file is left behind. A scan with
// nothing pending writes an empty file.
func TestWriteJournalSnapshotReplacesPreviousFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "journal.txt")
	for name, content := range map[string]string{
		"journal.txt":     "discovered\x1fold%2F\n",
		"journal.txt.tmp": "half written by a killed process",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
	}
	if err := writeJournalSnapshot(path, NewQueue(), NewJournalTracker(), noopFlusher{}); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(path); err != nil || len(data) != 0 {
		t.Errorf("journal with nothing pending = %q (err=%v), want empty", data, err)
	}
	if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
		t.Errorf("journal.txt.tmp is still there (err=%v), want removed", err)
	}
}

// TestWriteJournalSnapshotFlushesResultsBeforeReplacing — the result rows a
// snapshot relies on are on disk before the file that claims them appears.
func TestWriteJournalSnapshotFlushesResultsBeforeReplacing(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "journal.txt")
	if err := os.WriteFile(path, []byte("discovered\x1fold%2F\n"), 0644); err != nil {
		t.Fatal(err)
	}
	spy := &flushOrderSpy{journalPath: path}
	if err := writeJournalSnapshot(path, NewQueue(), NewJournalTracker(), spy); err != nil {
		t.Fatal(err)
	}
	if !spy.oldIntact {
		t.Error("journal.txt was already replaced when the result files were flushed")
	}
}

// TestWriteJournalSnapshotSyncsTempFileBeforeRename — the temp file reaches
// the disk before it replaces journal.txt, so after a power loss the file is
// either the whole old snapshot or the whole new one.
func TestWriteJournalSnapshotSyncsTempFileBeforeRename(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "journal.txt")
	if err := os.WriteFile(path, []byte("discovered\x1fold%2F\n"), 0644); err != nil {
		t.Fatal(err)
	}
	oldSync, oldDirSync := journalFileSync, journalDirSync
	t.Cleanup(func() { journalFileSync, journalDirSync = oldSync, oldDirSync })
	var synced []string
	journalFileSync = func(f *os.File) error {
		synced = append(synced, f.Name())
		if data, err := os.ReadFile(path); err != nil || string(data) != "discovered\x1fold%2F\n" {
			t.Errorf("journal.txt was already replaced when the temp file was fsynced: %q (err=%v)", data, err)
		}
		return nil
	}
	journalDirSync = func(string) error { return nil }
	q := NewQueue()
	q.Push("new/")
	if err := writeJournalSnapshot(path, q, NewJournalTracker(), noopFlusher{}); err != nil {
		t.Fatal(err)
	}
	if len(synced) != 1 || synced[0] != path+".tmp" {
		t.Errorf("fsynced %v, want exactly [%s]", synced, path+".tmp")
	}
	assertFileContent(t, dir, "journal.txt", "discovered\x1fnew%2F\n")
}

// TestWriteJournalSnapshotFailureKeepsOldFile — any failure before the
// rename leaves the previous snapshot untouched and removes the temp file.
func TestWriteJournalSnapshotFailureKeepsOldFile(t *testing.T) {
	const old = "discovered\x1fold%2F\n"
	setup := func(t *testing.T) (path string, q *Queue) {
		t.Helper()
		path = filepath.Join(t.TempDir(), "journal.txt")
		if err := os.WriteFile(path, []byte(old), 0644); err != nil {
			t.Fatal(err)
		}
		q = NewQueue()
		q.Push("new/")
		return path, q
	}
	checkKept := func(t *testing.T, path string, err error, want string) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("error = %v, want one containing %q", err, want)
		}
		if data, readErr := os.ReadFile(path); readErr != nil || string(data) != old {
			t.Errorf("journal = %q (err=%v) after a failed snapshot, want the old content", data, readErr)
		}
	}

	t.Run("result flush fails", func(t *testing.T) {
		path, q := setup(t)
		spy := &flushOrderSpy{journalPath: path, err: errors.New("disk on fire")}
		checkKept(t, path, writeJournalSnapshot(path, q, NewJournalTracker(), spy), "disk on fire")
	})
	t.Run("temp file cannot be opened", func(t *testing.T) {
		path, q := setup(t)
		if err := os.Mkdir(path+".tmp", 0755); err != nil { // a directory in the way
			t.Fatal(err)
		}
		checkKept(t, path, writeJournalSnapshot(path, q, NewJournalTracker(), noopFlusher{}), "journal.txt.tmp")
	})
	t.Run("temp file fsync fails", func(t *testing.T) {
		path, q := setup(t)
		oldSync, oldDirSync := journalFileSync, journalDirSync
		t.Cleanup(func() { journalFileSync, journalDirSync = oldSync, oldDirSync })
		journalFileSync = func(*os.File) error { return errors.New("io error") }
		journalDirSync = func(string) error { return nil }
		checkKept(t, path, writeJournalSnapshot(path, q, NewJournalTracker(), noopFlusher{}), "io error")
		if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
			t.Errorf("journal.txt.tmp left behind (err=%v)", err)
		}
	})
}

// TestWriteJournalSnapshotWritesStraightFromTheQueue — no copy is made:
// 200,000 queued prefixes are 24 bytes each and take well under a second.
func TestWriteJournalSnapshotWritesStraightFromTheQueue(t *testing.T) {
	dir := t.TempDir()
	q := NewQueue()
	for i := 0; i < 200_000; i++ {
		q.Push(fmt.Sprintf("d%07d/", i))
	}
	path := filepath.Join(dir, "journal.txt")
	start := time.Now()
	if err := writeJournalSnapshot(path, q, NewJournalTracker(), noopFlusher{}); err != nil {
		t.Fatal(err)
	}
	took := time.Since(start)
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("200,000 queued prefixes: %d bytes in %v", fi.Size(), took)
	if fi.Size() != 200_000*24 {
		t.Errorf("journal size = %d bytes, want %d (24 bytes per row)", fi.Size(), 200_000*24)
	}
	if took > 10*time.Second {
		t.Errorf("snapshot took %v, want far less (a copy or a per-row syscall would show here)", took)
	}
}

// TestStartJournalCheckpointsWritesFirstSnapshotSynchronously — the seeds are
// on disk before the scan starts, not one interval later.
func TestStartJournalCheckpointsWritesFirstSnapshotSynchronously(t *testing.T) {
	dir := t.TempDir()
	o, err := NewOutput(&Config{OutputDir: dir, IsCheck: true}, "test-bkt", FileInputNone)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { o.Close() })
	q := NewQueue()
	q.Push("root/")
	path := filepath.Join(dir, "journal.txt")
	r := StartJournalCheckpoints(q, NewJournalTracker(), o, path, time.Hour)
	defer r.Stop()
	data, err := os.ReadFile(path) // no waiting: it has to be there already
	if err != nil || string(data) != "discovered\x1froot%2F\n" {
		t.Errorf("journal right after Start = %q (err=%v), want the seed", data, err)
	}
}

// TestRunJournalCheckpointsTicksAndWritesFinalSnapshot — every tick rewrites
// the file as it is now; a failed snapshot keeps the previous one and the
// loop goes on; stopping writes one last snapshot.
func TestRunJournalCheckpointsTicksAndWritesFinalSnapshot(t *testing.T) {
	var failSync atomic.Int32
	oldSync, oldDirSync := journalFileSync, journalDirSync
	t.Cleanup(func() { journalFileSync, journalDirSync = oldSync, oldDirSync })
	journalFileSync = func(*os.File) error {
		if failSync.Load() == 1 {
			return errors.New("disk full")
		}
		return nil
	}
	journalDirSync = func(string) error { return nil }

	dir := t.TempDir()
	q := NewQueue()
	q.Push("a/")
	path, _, stop := startJournalLoop(t, dir, q, NewJournalTracker(), 10*time.Millisecond)
	defer stop()
	waitJournalContent(t, path, "discovered\x1fa%2F\n")

	q.Push("b/")
	waitJournalContent(t, path, "discovered\x1fb%2F\n")

	failSync.Store(1)
	q.Push("c/")
	time.Sleep(50 * time.Millisecond) // several ticks fail
	if data, _ := os.ReadFile(path); strings.Contains(string(data), "discovered\x1fc%2F\n") {
		t.Errorf("a failed snapshot replaced the file: %q", data)
	}
	failSync.Store(0)
	waitJournalContent(t, path, "discovered\x1fc%2F\n")

	q.Push("d/")
	stop()
	if data, err := os.ReadFile(path); err != nil || !strings.Contains(string(data), "discovered\x1fd%2F\n") {
		t.Errorf("final snapshot = %q (err=%v), want it to contain d/", data, err)
	}
}

// TestRunJournalCheckpointsLogsEachSnapshot — one line per snapshot with the
// numbers an operator needs on a 100M-directory bucket.
func TestRunJournalCheckpointsLogsEachSnapshot(t *testing.T) {
	var buf bytes.Buffer
	oldWriter, oldFlags := log.Writer(), log.Flags()
	log.SetOutput(&buf)
	log.SetFlags(0)
	t.Cleanup(func() { log.SetOutput(oldWriter); log.SetFlags(oldFlags) })

	dir := t.TempDir()
	q := NewQueue()
	q.Push("a/")
	tr := NewJournalTracker()
	tr.StartPrefix("c/", "")
	path, _, stop := startJournalLoop(t, dir, q, tr, time.Hour)
	stop()
	for _, want := range []string{"journal: snapshot", "queued=1", "in_flight=1", "bytes="} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("log line missing %q; got: %q", want, buf.String())
		}
	}
}

// TestCheckpointOrderAndDurability — the functional form of the ordering
// invariant: once the journal says a page is complete, the result line of
// its object is in the file, without Close.
func TestCheckpointOrderAndDurability(t *testing.T) {
	dir := t.TempDir()
	tr := NewJournalTracker()
	tr.StartPrefix("p", "")
	tr.RegisterPage("p", 1, "T1")
	q := NewQueue()
	path, o, stop := startJournalLoop(t, dir, q, tr, 10*time.Millisecond)
	defer stop()

	o.WriteCheckFailed("obj/k1") // the result row goes out before the terminal report
	tr.Terminal("p", 0)

	deadline := time.Now().Add(2 * time.Second)
	for {
		jdata, _ := os.ReadFile(path)
		fdata, ferr := os.ReadFile(filepath.Join(dir, "check_failed.txt"))
		if strings.Contains(string(jdata), "cursor\x1fp\x1fT1") &&
			ferr == nil && strings.Contains(string(fdata), "test-bkt\x1fobj%2Fk1") {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("invariant broken: journal=%q, check_failed=%q (err=%v)", jdata, fdata, ferr)
		}
		time.Sleep(2 * time.Millisecond)
	}
}
```

- [ ] **Step 3: 跑测试确认失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run 'TestParseJournalLineListed|TestTrackerHoldsOnly|TestWriteJournalSnapshot|TestStartJournalCheckpoints|TestRunJournalCheckpoints' -count=1 .`
Expected: 编译失败（`journalEventListed`、`journalInFlight`、`writeJournalSnapshot`、`journalFileSync` 等未定义）。

- [ ] **Step 4: 实现 `journal.go`**

按 Interfaces 和「要实现的规则」。行写入集中在一个函数里：`func writeSnapshotLines(w io.Writer, items []string, snap journalSnapshot) (int64, error)`，返回写入的字节数。

- [ ] **Step 5: 改 `lister.go` 和 `main.go`**

- `lister.go`：`Seed`、`SeedWithToken` 删掉 `RecordSeed` 调用和相应的注释；`processPrefix` 删掉 `AddDiscovered` 的循环，更新注释（发现就是入队）。
- `main.go`：
  - 建 tracker、`lister.SetJournal` 的位置不变（在启动任何 worker 之前）。
  - `StartJournalCheckpoints(q, journal, out, journalPath, journalInterval)` 挪到种子分支链结束之后、`if !seeded { q.Close() }` 之前。原因写进注释：续跑时文件是读完种子才开始写快照的，循环先启动会用一份空快照覆盖还没读完的 `-resume-journal` 文件。
  - 删掉 `CheckpointNow` 那一段和它的注释；`journalPath` 提到前面定义一次。

- [ ] **Step 6: 改写和删除 `journal_test.go` 里的旧测试**

| 测试或辅助 | 处理 |
|---|---|
| `TestParseJournalLineDiscoveredPrefix`、`TestParseJournalLineCursorSplitsOnSeparator`、`TestReplayJournalMalformedLine`、`TestReplayJournalMissingFile`、`TestReplayJournalEmptyFile`、`TestJournalEnabledOnlyMode2S3List`、`TestRunJournalZeroIntervalUsesDefault`、`perPrefixCountingS3`、`queueItems`、`writeJournal`、`containsString` | 不动 |
| `TestParseJournalLineEmptyPrefix` | 删掉 `done\x1f` 的断言 |
| `TestParseJournalLineMalformed` | 坏行里加 `"done\x1fp"` 和 `"listed\x1fonlytoken"` |
| `TestFormatJournalEvent` | 把 `done` 的用例换成 `{journalEventListed, "p", "T", "listed\x1fp\x1fT"}` 和 `{journalEventListed, "", "", "listed\x1f\x1f"}` |
| `TestReplayJournalLastEventWins` | 改名 `TestReplayJournalReadsAFullSnapshot`：文件是 `"discovered\x1fp\ncursor\x1fq\x1fT2\n"`，断言 `p` 被发现、`q` 的 Token 是 `T2` |
| `TestReplayJournalDropsTornTail` | 改名 `TestReplayJournalRejectsTornTail`：断言返回错误 |
| `findCursor`、`startCheckpointLoop` | 删除（换成 `findInFlight`、`startJournalLoop`） |
| `TestTrackerPageCompletesWhenAllTerminals`、`TestTrackerConsecutivePagesRequired`、`TestTrackerFrozenOnPartialPage` | `findCursor` 换成 `findInFlight` |
| `TestTrackerDoneRequiresPaginationDoneAndAllPages`、`TestTrackerEmptyPrefixDoneInOnePage`、`TestTrackerDiscoveredDeltaAndCommit`、`TestTrackerDropAfterCommit` | 删除，`TestTrackerHoldsOnlyTakenUnfinishedPrefixes` 覆盖 |
| `TestTrackerSeedTokenPreservedBeforeFirstPage` | 删除，`TestTrackerPageStartsWithTheStartToken` 覆盖 |
| `TestTrackerLateTerminalIgnored` | 最后的断言改成 `tr.trackedPrefixes() == 0` |
| `TestListerJournalRegistersPages`、`TestListerJournalPipeKeyFlowsNormally`、`TestListerJournalListOnlyTerminals` | 最后的断言改成 `tr.trackedPrefixes() != 0` |
| `TestListerJournalDiscoversBeforeEmission` | 删除，Task 3 的 `TestListerEnqueuesSubPrefixesBeforeRegisteringPage` 覆盖 |
| `TestCheckerJournalTerminalAfterHandle`、`TestListerRegistersPrefixWhenPopped` | `findCursor` 换成 `findInFlight` |
| `TestSnapshotEmitsCursorWithPipeOrNewlineToken` | 重写（见下） |
| `TestCheckpointOrderAndDurability` | 移到 `journal_checkpoint_test.go`（Step 2 里已经写好），删掉原处 |
| `TestCheckpointImmediateFirstWrite`、`TestCheckpointPostSeedTrigger`、`TestCheckpointFinalOnStop`、`TestCheckpointBatchOrderDiscoveredFirst`、`TestCheckpointCommitClearsDelta`、`TestAppendJournalBatchRollsBackShortWrite`（和 `shortWriteFile`） | 删除，Step 2 的新测试覆盖 |
| `TestSeedFromJournal` | 去掉 `Done` 的用例 |
| `TestJournalResumeRoundTrip` | 去掉对 `Done` 的断言 |
| `TestJournalResumeDoesNotEnqueueAJournaledSubprefixTwice` | 文件里去掉 `root%2Fsub-done%2F` 的两行，期望里去掉 `sub-done` |
| `TestJournalResumeKeepsAFinishedSubprefixDone` | 删除（没有 `discovered`、`done` 行了，这个状态不会出现） |

`TestSnapshotEmitsCursorWithPipeOrNewlineToken` 重写成：

```go
// TestSnapshotEmitsCursorWithPipeOrNewlineToken — the \x1f+escape grammar
// round-trips any token, as a resume token and as a listed page token. V1
// NextMarker is a real key and may contain "|" or "\n".
func TestSnapshotEmitsCursorWithPipeOrNewlineToken(t *testing.T) {
	tr := NewJournalTracker()
	tr.StartPrefix("p1", "")
	tr.RegisterPage("p1", 1, "tok|pipe")
	tr.Terminal("p1", 0)
	tr.RegisterPage("p1", 1, "next") // listed, not complete
	tr.StartPrefix("p2", "")
	tr.RegisterPage("p2", 1, "tok\nnl")
	tr.Terminal("p2", 0)
	want := map[string]journalInFlight{
		"p1": {Prefix: "p1", Token: "tok|pipe", Listed: []string{"tok|pipe"}},
		"p2": {Prefix: "p2", Token: "tok\nnl"},
	}
	snap := tr.Snapshot()
	if len(snap.InFlight) != len(want) {
		t.Fatalf("snapshot has %d rows, want %d: %+v", len(snap.InFlight), len(want), snap.InFlight)
	}
	for _, e := range snap.InFlight {
		if !reflect.DeepEqual(e, want[e.Prefix]) {
			t.Errorf("row = %+v, want %+v", e, want[e.Prefix])
		}
		for _, tok := range append([]string{e.Token}, e.Listed...) {
			ev, err := parseJournalLine(formatJournalEvent(e.Prefix, tok, journalEventCursor))
			if err != nil || ev.Token != tok {
				t.Errorf("token round-trip = (%q, %v), want %q", ev.Token, err, tok)
			}
		}
	}
}
```

- [ ] **Step 7: 跑测试确认通过**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -count=1 .`
Expected: PASS。gofmt 检查 `journal.go`、`lister.go`、`main.go`、`journal_test.go`、`journal_checkpoint_test.go` 不输出文件名。

- [ ] **Step 8: 全量带竞态检测**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race ./...`
Expected: PASS。

- [ ] **Step 9: 提交**

```bash
git -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool add chunked_check_tool/journal.go chunked_check_tool/journal_test.go chunked_check_tool/journal_checkpoint_test.go chunked_check_tool/lister.go chunked_check_tool/main.go
git -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool commit -m "feat(journal): journal.txt is a full snapshot of the unfinished directories" -m "The journal used to be an append-only log: one discovered and one done row per directory, so about 4.2 GB for a 100M-directory bucket, and a resume had to read all of it and build an 11-15 GB table before it could start. It is now overwritten with the current state at every checkpoint: one row per queued directory, one row per taken-and-unfinished directory, and one listed row per page that was listed but whose objects are not all checked. Nothing accumulates, and the tracker only holds the taken, unfinished prefixes." -m "A snapshot is written while the queue lock is held, so the queue and the tracker are one instant: result files are flushed and fsynced, the rows are written to a temp file that is fsynced, then it is renamed over journal.txt and the directory is fsynced. A failed snapshot keeps the previous file and the scan goes on. Queue.Len no longer blocks on that lock. The loop now starts after seeding and writes the first snapshot synchronously, so it cannot overwrite a resume file that is still being read; CheckpointNow is gone." -m "The resume side keeps its full-table replay for now (only done rows are gone and a torn last line is an error); the next change replaces it with a streaming reader. Verification: snapshot content, ordering, failure and loop behaviour are pinned in journal_checkpoint_test.go; go test -race ./... passes."
```

---

### Task 5: 续跑逐行读，`listed` 小表，列举 worker 在第一份快照之后启动

> **执行后的修正（2026-11-28，任务 5 审查发现）。** 下文里 `listed` 行的格式是「前缀加页起始 token」两个字段，按这个做出来之后审查发现会漏：续跑时同一页的边界往后挪了（`max_keys` 调大、两次运行之间有删除、服务端分页 bug 时有时无），页尾巴上的子目录上一轮没列过，却被一起跳过。修正为 `listed\x1f<前缀>\x1f<起始 token>\x1f<结束 token>`，起始和结束都对得上才跳过子目录。以 spec 的 §3、§4、§5.7 为准；任务 6、任务 7 的文字已经按修正后的格式改过。同一轮里的第二次修正：进度表给每一页记下它自己的起始 token（`RegisterPage` 多一个参数），同一个目录在一轮里被列两次时两次列举不再混在一起，见 spec §5.7。

续跑不再把文件读进一张全量表，而是逐行处理：目录行进队列，`listed` 行进列举器的一张小表。小表只记「被杀时已经列出来、对象没检查完」的那几十页。

worker 改到第一份快照之后启动（spec §6）是和逐行读一起落的：文件是一边读一边入队的，worker 如果已经在跑，一个目录刚入队、它后面的 `listed` 行还没读到，worker 就会把这一页的子目录再入队一遍；文件中途有坏行时，前面的目录也已经在扫了。

**Files:**
- Create: `journal_resume.go`（`seedFromJournal` 从 `journal.go` 挪过来重写）
- Modify: `journal.go`（删除 `ReplayJournal`、`applyJournalEvent`、`journalState`、`loadJournalForResume`）
- Modify: `lister.go`（`listedPages`、`AddListedPage`；删除 `resumed`、`SetResumed` 和 `processPrefix` 里按 `resumed` 过滤的那段）
- Modify: `main.go`（续跑分支、worker 启动顺序、`-resume-journal` 的帮助文字）
- Modify: `journal_test.go`
- Create: `journal_resume_test.go`

**Interfaces:**
- Produces（Task 6 依赖）:
  - `func seedFromJournal(path string, l *Lister) (seeded bool, err error)`：逐行读。`discovered` 行调 `l.Seed`，`cursor` 行调 `l.SeedWithToken`，`listed` 行调 `l.AddListedPage`。读到底没有任何目录入队也算出错。
  - `type journalPageID struct{ prefix, token string }`
  - `func (l *Lister) AddListedPage(prefix, token string)`：往 `l.listedPages map[journalPageID]struct{}` 里加一项（没有就建）。
- 错误文字（测试按子串断言）:
  - 打不开、读取出错：`journal %q: %w`
  - 末行没有换行符：`journal %q ends with a torn line (the file was truncated)`
  - 坏行：`journal %q line %d: %w`（行号从 1 起）
  - 没有目录入队：`journal %q has no pending directories: the run that wrote it had nothing left to do, or the path is wrong`
- 删除：`ReplayJournal`、`applyJournalEvent`、`journalState`、`loadJournalForResume`、`Lister.resumed`、`Lister.SetResumed`。

**要实现的规则**:

- `seedFromJournal` 用 `bufio.Scanner` 逐行读（缓冲上限 1 MB，和现在一样）。末行有没有换行符先用文件大小判断：读最后一个字节，不是 `'\n'` 就报错。
- `processPrefix`：本页的起始 token 就是这次请求用的 `continuationToken`。`l.listedPages` 里有 `journalPageID{prefix, continuationToken}` 时，本页的子目录不入队；页照常登记，对象照常推给检查 worker。`listedPages` 是 `nil` 时查表返回零值，所以平时扫描没有额外开销，也不需要判空。
- `main.go`：
  - `-resume-journal` 分支：`seeded, err = seedFromJournal(resumeJournal, lister)`，出错赋给 `seedErr`。
  - 启动列举 worker 的循环包成一个局部函数。`list_type=1` 照旧在种子之前启动（主协程边翻根目录边放子目录）。`list_type=2` 在种子之后：`seedErr == nil` 时先 `StartJournalCheckpoints`（同步写第一份快照），再启动列举 worker；`seedErr != nil` 时不启动快照循环、不启动列举 worker，`q.Close()`。种子没出错但一行都没有（`seeded == false`）照旧启动，worker 见到关闭的队列直接退出。
  - `-resume-journal` 的帮助文字改成：`resume file path: journal.txt from a prior Mode 2 run killed by kill -9; seeds every directory that run had not finished (in-flight ones from their cursor). Mode 2 only; mutually exclusive with the other file flags; -prefix must be empty (the journal defines the scope)`。

- [ ] **Step 1: 写失败的测试**（新文件 `journal_resume_test.go`）

```go
func TestSeedFromJournalSeedsRowsInFileOrder(t *testing.T) {
	journal := writeJournal(t, "discovered\x1fa%2F\ncursor\x1fb%2F\x1fT\nlisted\x1fb%2F\x1fT\n")
	l := NewLister(NewQueue(), nil, NewStats(), &Config{ListType: 2, IsCheck: true})
	seeded, err := seedFromJournal(journal, l)
	if err != nil || !seeded {
		t.Fatalf("seedFromJournal = (%v, %v), want (true, nil)", seeded, err)
	}
	items := queueItems(l.queue)
	if len(items) != 2 || items[0] != "a/" || items[1] != "b/\x00T" {
		t.Errorf("queue = %q, want [a/ b/ from T]", items)
	}
	if _, ok := l.listedPages[journalPageID{"b/", "T"}]; !ok {
		t.Errorf("the listed page (b/ from T) is not in the table: %v", l.listedPages)
	}
	if _, ok := l.listedPages[journalPageID{"a/", ""}]; ok {
		t.Errorf("a/ has no listed row but is in the table: %v", l.listedPages)
	}
}

// TestSeedFromJournalRejectsUnusableFiles — every way a snapshot can be
// unusable is an error. None of them may turn into a partial scan.
func TestSeedFromJournalRejectsUnusableFiles(t *testing.T) {
	cases := []struct{ name, content, wantErr string }{
		{"empty file", "", "no pending directories"},
		{"only listed rows", "listed\x1fb%2F\x1fT\n", "no pending directories"},
		{"torn last line", "discovered\x1fa%2F\ncursor\x1fb%2F\x1fT", "torn"},
		{"old done row", "discovered\x1fa%2F\ndone\x1fb%2F\n", `line 2: unknown journal verb "done"`},
		{"nonsense row", "discovered\x1fa%2F\nnonsense\n", "line 2"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			l := NewLister(NewQueue(), nil, NewStats(), &Config{ListType: 2, IsCheck: true})
			_, err := seedFromJournal(writeJournal(t, c.content), l)
			if err == nil || !strings.Contains(err.Error(), c.wantErr) {
				t.Errorf("error = %v, want one containing %q", err, c.wantErr)
			}
		})
	}
	t.Run("missing file", func(t *testing.T) {
		l := NewLister(NewQueue(), nil, NewStats(), &Config{ListType: 2, IsCheck: true})
		if _, err := seedFromJournal(filepath.Join(t.TempDir(), "nope.txt"), l); err == nil {
			t.Error("a missing journal returned nil error")
		}
	})
}

// TestJournalResumeRoundTrip — a snapshot taken mid-scan seeds the next run
// with exactly what was not finished: queued directories from their rows,
// taken directories from their cursor, listed pages in the small table.
func TestJournalResumeRoundTrip(t *testing.T) {
	q := NewQueue()
	q.Push("root/sub/")
	tr := NewJournalTracker()
	tr.StartPrefix("root/", "")
	tr.RegisterPage("root/", 1, "tok2") // page 0
	tr.Terminal("root/", 0)              // page 0 complete
	tr.RegisterPage("root/", 2, "tok3") // page 1: listed, objects not checked
	path := filepath.Join(t.TempDir(), "journal.txt")
	if err := writeJournalSnapshot(path, q, tr, noopFlusher{}); err != nil {
		t.Fatal(err)
	}
	l2 := NewLister(NewQueue(), nil, NewStats(), &Config{ListType: 2, IsCheck: true})
	if seeded, err := seedFromJournal(path, l2); err != nil || !seeded {
		t.Fatalf("seedFromJournal = (%v, %v), want (true, nil)", seeded, err)
	}
	items := queueItems(l2.queue)
	if len(items) != 2 || items[0] != "root/sub/" || items[1] != "root/\x00tok2" {
		t.Errorf("resume seeds = %q, want [root/sub/ root/ from tok2]", items)
	}
	if _, ok := l2.listedPages[journalPageID{"root/", "tok2"}]; !ok {
		t.Errorf("the listed page is missing from the table: %v", l2.listedPages)
	}
}

// TestJournalResumeDoesNotEnqueueAListedSubprefixTwice — a resumed prefix
// re-lists the page its cursor points at. That page's sub-prefixes are rows
// of the same snapshot, so they are already queued; the listed row is what
// keeps the lister from queueing them a second time.
func TestJournalResumeDoesNotEnqueueAListedSubprefixTwice(t *testing.T) {
	journal := writeJournal(t, strings.Join([]string{
		"discovered\x1froot%2Fsub-new%2F",
		"cursor\x1froot%2F\x1froottok2",
		"listed\x1froot%2F\x1froottok2",
	}, "\n")+"\n")
	fake := &perPrefixCountingS3{scriptedS3: &scriptedS3{pages: map[string][]pageResult{
		// scriptedS3 serves a prefix's pages in request order: root/ is first
		// requested from roottok2, so its first page here is the listed one.
		"root/": {
			{prefixes: []string{"root/sub-new/"}, nextToken: "roottok3"},
			{prefixes: []string{"root/sub-late/"}, nextToken: ""},
		},
		"root/sub-new/":  {{nextToken: ""}},
		"root/sub-late/": {{nextToken: ""}},
	}}, calls: map[string]int{}}
	cfg := &Config{OutputDir: t.TempDir(), ListType: 2, IsCheck: true}
	out, _ := NewOutput(cfg, "test-bkt", FileInputNone)
	defer out.Close()
	l := NewLister(NewQueue(), out, NewStats(), cfg)
	if seeded, err := seedFromJournal(journal, l); err != nil || !seeded {
		t.Fatalf("seedFromJournal = (%v, %v), want (true, nil)", seeded, err)
	}
	objCh := make(chan VerifyTask, 16)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go l.Run(&wg, objCh, i, fake, nil)
	}
	wg.Wait()
	close(objCh)

	// root/ is listed from its cursor (2 pages). sub-new/ was seeded from the
	// snapshot and is on the listed page, so it is not queued again.
	// sub-late/ is on the next page, which the snapshot never saw: listed once.
	want := map[string]int{"root/": 2, "root/sub-new/": 1, "root/sub-late/": 1}
	for prefix, n := range want {
		if got := fake.calls[prefix]; got != n {
			t.Errorf("LIST calls for %q = %d, want %d", prefix, got, n)
		}
	}
	if len(fake.calls) != len(want) {
		t.Errorf("listed prefixes = %v, want exactly %v", fake.calls, want)
	}
}

// TestJournalResumeSecondKillStillSkips — the resume round registers the
// re-listed page again, so its own snapshot carries the same listed row: a
// second kill and resume skips the sub-prefixes again.
func TestJournalResumeSecondKillStillSkips(t *testing.T) {
	journal := writeJournal(t, "discovered\x1froot%2Fsub%2F\ncursor\x1froot%2F\x1froottok2\nlisted\x1froot%2F\x1froottok2\n")
	const normal = "0123456789abcdef0123456789abcdef"
	fake := &scriptedS3{pages: map[string][]pageResult{
		"root/": {{objs: []ObjectInfo{{Key: "root/a", ETag: normal}}, prefixes: []string{"root/sub/"}, nextToken: ""}},
	}}
	l, tr := newJournaledLister(t)
	if seeded, err := seedFromJournal(journal, l); err != nil || !seeded {
		t.Fatalf("seedFromJournal = (%v, %v), want (true, nil)", seeded, err)
	}
	// Take root/ out of the queue the way Run does.
	for {
		item, ok := l.queue.Pop(l.onStart)
		if !ok {
			t.Fatal("root/ was not seeded")
		}
		if strings.HasPrefix(item, "root/\x00") {
			break
		}
	}
	objCh := make(chan VerifyTask, 1)
	l.processPrefix("root/", "roottok2", objCh, fake, nil)
	if items := queueItems(l.queue); containsString(items, "root/sub/") {
		t.Errorf("root/sub/ was queued a second time; queue = %v", items)
	}
	path := filepath.Join(t.TempDir(), "journal.txt")
	if err := writeJournalSnapshot(path, l.queue, tr, noopFlusher{}); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil || !strings.Contains(string(data), "listed\x1froot%2F\x1froottok2\n") {
		t.Errorf("this round's snapshot lost the listed row: %q (err=%v)", data, err)
	}
}
```

- [ ] **Step 2: 写失败的测试**（加到 `journal_test.go`）

```go
// TestListerResumeSkipsSubPrefixesOfAListedPage — the page was listed by
// the killed run and its sub-prefixes are queued from the snapshot. Listing
// it again checks its objects again but must not queue the sub-prefixes
// again. The page is still registered, so this round's snapshot knows it
// was listed.
func TestListerResumeSkipsSubPrefixesOfAListedPage(t *testing.T) {
	l, tr := newJournaledLister(t)
	l.AddListedPage("root/", "T2")
	tr.StartPrefix("root/", "T2")
	const normal = "0123456789abcdef0123456789abcdef"
	fake := &scriptedS3{pages: map[string][]pageResult{
		"root/": {{objs: []ObjectInfo{{Key: "root/a", ETag: normal}}, prefixes: []string{"root/sub/"}, nextToken: ""}},
	}}
	objCh := make(chan VerifyTask, 1)
	l.processPrefix("root/", "T2", objCh, fake, nil)
	if items := queueItems(l.queue); containsString(items, "root/sub/") {
		t.Errorf("a sub-prefix of a listed page was queued again: %v", items)
	}
	want := journalInFlight{Prefix: "root/", Token: "T2", Listed: []string{"T2"}}
	if e := findInFlight(tr.Snapshot(), "root/"); e == nil || !reflect.DeepEqual(*e, want) {
		t.Errorf("row = %+v, want %+v", e, want)
	}
}

// TestListerEnqueuesSubPrefixesOfAnUnlistedPage — the page at the cursor was
// not listed before the kill (the worker had not got that far), so the
// snapshot has no listed row for it and its sub-prefixes are not queued.
// Skipping them would lose them.
func TestListerEnqueuesSubPrefixesOfAnUnlistedPage(t *testing.T) {
	l, _ := newJournaledLister(t)
	const normal = "0123456789abcdef0123456789abcdef"
	fake := &scriptedS3{pages: map[string][]pageResult{
		"root/": {{objs: []ObjectInfo{{Key: "root/a", ETag: normal}}, prefixes: []string{"root/sub/"}, nextToken: ""}},
	}}
	objCh := make(chan VerifyTask, 1)
	l.processPrefix("root/", "T2", objCh, fake, nil)
	if items := queueItems(l.queue); !containsString(items, "root/sub/") {
		t.Errorf("sub-prefixes of a page that was never listed were not queued: %v", items)
	}
}

// TestListerListedPageNeedsTheExactToken — listed pages are told apart by
// their start token: a page reached through another token is another page.
func TestListerListedPageNeedsTheExactToken(t *testing.T) {
	l, _ := newJournaledLister(t)
	l.AddListedPage("root/", "T1")
	const normal = "0123456789abcdef0123456789abcdef"
	fake := &scriptedS3{pages: map[string][]pageResult{
		"root/": {{objs: []ObjectInfo{{Key: "root/a", ETag: normal}}, prefixes: []string{"root/sub/"}, nextToken: ""}},
	}}
	objCh := make(chan VerifyTask, 1)
	l.processPrefix("root/", "T2", objCh, fake, nil)
	if items := queueItems(l.queue); !containsString(items, "root/sub/") {
		t.Errorf("the sub-prefix of a page with another start token was skipped: %v", items)
	}
}
```

- [ ] **Step 3: 跑测试确认失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run 'TestSeedFromJournal|TestJournalResume|TestListerResumeSkips|TestListerEnqueuesSubPrefixesOfAnUnlistedPage|TestListerListedPageNeedsTheExactToken' -count=1 .`
Expected: 编译失败（`seedFromJournal` 参数不对、`journalPageID`、`AddListedPage` 未定义）。

- [ ] **Step 4: 实现**

按 Interfaces 和「要实现的规则」改 `journal_resume.go`、`journal.go`、`lister.go`、`main.go`。

- [ ] **Step 5: 清理 `journal_test.go` 里 Task 4 留下的临时续跑测试**

- `TestReplayJournalReadsAFullSnapshot`、`TestReplayJournalRejectsTornTail`、`TestReplayJournalMalformedLine`、`TestReplayJournalMissingFile`、`TestReplayJournalEmptyFile`、`TestLoadJournalForResumeEmpty`、`TestLoadJournalForResumeMissing`、`TestSeedFromJournal`：全部删除，Step 1 的 `TestSeedFromJournal*` 覆盖。
- `TestJournalResumeRoundTrip`、`TestJournalResumeDoesNotEnqueueAJournaledSubprefixTwice`：删除旧版本，新版本在 `journal_resume_test.go` 里。
- 包里如果不再有调用方，`writeJournal` 辅助函数跟着挪到 `journal_resume_test.go`（新测试在用它）。

- [ ] **Step 6: 跑测试确认通过**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -count=1 .`
Expected: PASS。gofmt 检查 `journal.go`、`journal_resume.go`、`lister.go`、`main.go`、`journal_test.go`、`journal_resume_test.go` 不输出文件名。

- [ ] **Step 7: 全量带竞态检测**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race ./...`
Expected: PASS。

- [ ] **Step 8: 提交**

```bash
git -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool add chunked_check_tool/journal.go chunked_check_tool/journal_resume.go chunked_check_tool/journal_resume_test.go chunked_check_tool/journal_test.go chunked_check_tool/lister.go chunked_check_tool/main.go
git -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool commit -m "feat(journal): resume streams the snapshot and skips sub-prefixes of listed pages" -m "A resume read the whole file into a map of every directory it mentioned. The map also served as the guard against queueing a re-listed page's sub-prefixes twice, so it could not simply be dropped. The file is now read line by line: directory rows go straight into the queue and listed rows, one per page the killed run had listed without finishing its objects, go into a small table keyed by prefix and start token. A page re-listed through the same token does not hand its sub-prefixes to the queue again; a page reached through any other token is listed normally, so a page the killed run never got to is never skipped." -m "Mode 2 list workers now start after seeding and the first snapshot. With the file streamed into the queue, a worker that was already running could take a directory before the reader reached its listed rows, and a malformed line would leave the first part of the bucket already being scanned. Any read error now scans nothing and leaves the file untouched." -m "Verification: resume seeding, every unusable file, the round trip, a second kill, and the three listed-page cases are pinned in journal_resume_test.go; go test -race ./... passes."
```

---

### Task 6: `run()` 层面的三个测试

前面测的是部件。这里用假 S3 驱动真实的 `run()`，确认接线：扫完之后 `journal.txt` 是空文件；续跑读到坏文件时什么都不扫、不覆盖它；续跑只列快照里写的目录。

**Files:**
- Create: `main_journal_test.go`

**Interfaces:**
- Consumes: `run(cfg, bucket, prefix, startAfter, checkFile, backupFile, resumeList, resumeJournal string, stdout io.Writer) error`、`writeJournal`、`assertFileContent`、`md5Hex`。

- [ ] **Step 1: 写测试**（新文件 `main_journal_test.go`）

测试辅助：

```go
// fakeListS3 is an httptest S3 server for Mode 2 runs through run(). A GET on
// the bucket path is a LIST (V2, delimiter "/"); anything under it is an
// object GET. The SDK adds a query string to every request, so LIST is told
// apart by the path, never by the presence of query parameters.
type fakeListS3 struct {
	*httptest.Server
	pages map[string]string // "prefix|token" → ListBucketResult XML
	objs  map[string]string // key → body
	mu    sync.Mutex
	lists []string // "prefix|token" of every LIST request
	gets  int
}

func newFakeListS3() *fakeListS3 {
	f := &fakeListS3{pages: map[string]string{}, objs: map[string]string{}}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery == "location=" {
			io.WriteString(w, `<LocationConstraint>us-east-1</LocationConstraint>`)
			return
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if r.URL.Path == "/srcbucket" {
			q := r.URL.Query()
			key := q.Get("prefix") + "|" + q.Get("continuation-token")
			f.lists = append(f.lists, key)
			w.Header().Set("Content-Type", "application/xml")
			io.WriteString(w, f.pages[key])
			return
		}
		f.gets++
		io.WriteString(w, f.objs[strings.TrimPrefix(r.URL.Path, "/srcbucket/")])
	}))
	return f
}

// pageXML renders one complete (not truncated) page.
func pageXML(objs map[string]string, prefixes ...string) string {
	var b strings.Builder
	b.WriteString(`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>srcbucket</Name><IsTruncated>false</IsTruncated>`)
	for _, k := range slices.Sorted(maps.Keys(objs)) {
		fmt.Fprintf(&b, `<Contents><Key>%s</Key><ETag>&#34;%s&#34;</ETag><Size>%d</Size></Contents>`, k, md5Hex([]byte(objs[k])), len(objs[k]))
	}
	for _, p := range prefixes {
		fmt.Fprintf(&b, `<CommonPrefixes><Prefix>%s</Prefix></CommonPrefixes>`, p)
	}
	b.WriteString(`</ListBucketResult>`)
	return b.String()
}

func host(f *fakeListS3) string { return strings.TrimPrefix(f.URL, "http://") }

func mode2Config(f *fakeListS3, dir string) *Config {
	return &Config{
		Endpoints: []string{host(f)}, Scheme: "http", AK: "t", SK: "t", OutputDir: dir,
		ListType: 2, ListAPIVersion: 2, ListConcurrency: 2, CheckConcurrency: 2, MaxKeys: 1000,
		IsCheck: true, IsSuccessLog: true, MultipartCheckMode: MultipartCheckModeOff,
		ProgressInterval: 1000,
	}
}
```

测试：

```go
// TestRunMode2CompletedScanLeavesAnEmptyJournal — a scan that finishes has
// nothing pending: the final snapshot is an empty file and no temp file is
// left behind.
func TestRunMode2CompletedScanLeavesAnEmptyJournal(t *testing.T) {
	f := newFakeListS3()
	defer f.Close()
	f.pages["|"] = pageXML(map[string]string{"top": "top body"}, "a/")
	f.pages["a/|"] = pageXML(map[string]string{"a/x": "x body"})
	f.objs["top"], f.objs["a/x"] = "top body", "x body"
	dir := t.TempDir()
	var buf bytes.Buffer
	if err := run(mode2Config(f, dir), "srcbucket", "", "", "", "", "", "", &buf); err != nil {
		t.Fatalf("run: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(dir, "journal.txt")); err != nil || len(data) != 0 {
		t.Errorf("journal after a completed scan = %q (err=%v), want empty", data, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "journal.txt.tmp")); !os.IsNotExist(err) {
		t.Errorf("journal.txt.tmp left behind (err=%v)", err)
	}
	if data, err := os.ReadFile(filepath.Join(dir, "_unknown", "ok_objects.txt")); err != nil || strings.Count(string(data), "\n") != 2 {
		t.Errorf("ok_objects.txt = %q (err=%v), want 2 rows", data, err)
	}
}

// TestRunResumeJournalBadFileScansNothingAndKeepsTheFile — the output dir is
// the killed run's directory, so the file being resumed is the file this run
// would overwrite. When it cannot be read the run must scan nothing, leave
// the file alone and fail: scanning part of it, or overwriting it, loses
// directories for good.
func TestRunResumeJournalBadFileScansNothingAndKeepsTheFile(t *testing.T) {
	f := newFakeListS3()
	defer f.Close()
	f.pages["a/|"] = pageXML(map[string]string{"a/x": "x body"})
	f.objs["a/x"] = "x body"
	dir := t.TempDir()
	const bad = "discovered\x1fa%2F\ndone\x1fb%2F\n" // the old append-only format
	journal := filepath.Join(dir, "journal.txt")
	if err := os.WriteFile(journal, []byte(bad), 0644); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	err := run(mode2Config(f, dir), "srcbucket", "", "", "", "", "", journal, &buf)
	if err == nil || !strings.Contains(err.Error(), "line 2") {
		t.Errorf("run error = %v, want one naming line 2", err)
	}
	if data, readErr := os.ReadFile(journal); readErr != nil || string(data) != bad {
		t.Errorf("journal.txt = %q (err=%v), want it untouched", data, readErr)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.lists) != 0 || f.gets != 0 {
		t.Errorf("the run talked to S3 (%d LIST, %d GET); want no requests", len(f.lists), f.gets)
	}
}

// TestRunResumeJournalListsOnlyWhatTheSnapshotSays — directories named in
// the snapshot are listed, the rest of the bucket is not, and a listed
// page's sub-prefixes are not listed again.
func TestRunResumeJournalListsOnlyWhatTheSnapshotSays(t *testing.T) {
	f := newFakeListS3()
	defer f.Close()
	f.pages["a/|"] = pageXML(map[string]string{"a/x": "x body"})
	f.pages["b/|B1"] = pageXML(map[string]string{"b/y": "y body"}, "b/sub/")
	f.pages["b/sub/|"] = pageXML(map[string]string{"b/sub/z": "z body"})
	f.objs["a/x"], f.objs["b/y"], f.objs["b/sub/z"] = "x body", "y body", "z body"
	dir := t.TempDir()
	journal := writeJournal(t, "discovered\x1fa%2F\ncursor\x1fb%2F\x1fB1\nlisted\x1fb%2F\x1fB1\x1f\n")
	var buf bytes.Buffer
	if err := run(mode2Config(f, dir), "srcbucket", "", "", "", "", "", journal, &buf); err != nil {
		t.Fatalf("run: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(dir, "_unknown", "ok_objects.txt")); err != nil ||
		!strings.Contains(string(data), "srcbucket\x1fa%2Fx\n") ||
		!strings.Contains(string(data), "srcbucket\x1fb%2Fy\n") ||
		strings.Count(string(data), "\n") != 2 {
		t.Errorf("ok_objects.txt = %q (err=%v), want exactly a/x and b/y", data, err)
	}
	f.mu.Lock()
	got := map[string]int{}
	for _, k := range f.lists {
		got[k]++
	}
	f.mu.Unlock()
	if want := map[string]int{"a/|": 1, "b/|B1": 1}; !reflect.DeepEqual(got, want) {
		t.Errorf("LIST requests = %v, want %v", got, want)
	}
	if data, err := os.ReadFile(filepath.Join(dir, "journal.txt")); err != nil || len(data) != 0 {
		t.Errorf("journal after the resumed scan finished = %q (err=%v), want empty", data, err)
	}
}
```

- [ ] **Step 2: 跑测试**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run 'TestRunMode2CompletedScan|TestRunResumeJournal' -count=1 -v .`
Expected: 三个都 PASS。

如果哪个 FAIL，是 `main.go` 的接线有问题：按 systematic-debugging 先找到根因再改，修在同一个提交里，提交信息写明修了什么。

- [ ] **Step 3: 全量带竞态检测**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race ./...`
Expected: PASS。

- [ ] **Step 4: 提交**

```bash
git -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool add chunked_check_tool/main_journal_test.go
git -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool commit -m "test(main): drive the snapshot journal through run() with a fake S3" -m "The journal parts were tested on their own. These three run the real run() against an httptest S3 server: a completed scan leaves an empty journal.txt and no temp file; resuming from a malformed file in the same output directory scans nothing, makes no S3 request and leaves the file untouched; a resume lists only what the snapshot names and does not list a listed page's sub-prefixes again." -m "go test -race ./... passes."
```

---

### Task 7: 文档

**Files:**
- Modify: `AGENTS.md`
- Modify: `README.md`
- Modify: `config.yaml`（注释）

事实以 spec 为准。只改和这次改动有关的句子，别的地方不动，尤其不要顺手重排不变量的编号（交叉引用整体偏 1 是已知问题，单独处理）。

- [ ] **Step 1: 改 `AGENTS.md` §3 模块布局表**

| 行 | 改成什么 |
|---|---|
| `main.go` | 补一句：`list_type=2` 时快照循环和列举 worker 都在种子之后启动，第一份快照同步写 |
| `lister.go` | `resumed`（`-resume-journal` 轮留用的重放前缀表）那段换成 `listedPages`：`-resume-journal` 轮的小表，键是「前缀、页起始 token、页结束 token」，两头都对得上的页重列时子目录不入队。补一句：目录被取走时经 `Queue.Pop` 的回调登记进进度表 |
| `output.go` | `FlushAndWait` 换成 `FlushAndSync`：排空通道、刷盘、对每个已打开的结果文件 fsync，出错返回 |
| `queue.go` | `Pop(onPop)` 的回调在队列锁内、条目离开队列之后执行；`Len` 读计数器，不拿锁；`snapshot` 在锁内把条目切片交给回调 |
| 新增一行 `journal_resume.go` | `seedFromJournal`：逐行读快照，目录行入队，`listed` 行进 `Lister.listedPages` |

- [ ] **Step 2: 改 `AGENTS.md` §4 的不变量 7、19、20**

- 不变量 7（Add-before-Push）末尾加一句：子目录入队还在「登记这一页」之前，见不变量 20 的 ①。
- 不变量 19：
  - 「例外：Mode 2 的页级 journal——1 行/1000 对象，见不变量 21」改成：例外是 Mode 2 的 `journal.txt`，每个未完成的目录一行，见不变量 20。
  - 「无 fsync：write() 落 page cache 即扛进程死，fsync 只防整机断电（另一级耐久性，不需要）」改成：结果文件平时不 fsync（周期 flush 只防进程被杀）；每次 journal 快照时由 `Output.FlushAndSync` 把结果文件刷盘并 fsync，快照文件自己也是 fsync 之后才改名。这是整机断电之后续跑不漏检的保证（不变量 20）。
- 不变量 20 整条重写，要点如下（措辞用平实的中文，和 spec §5 一致）:
  - **启用条件**：不变。`journal.txt` 每次快照整体覆盖，不再追加。
  - **文件是某一时刻的完整状态**：三种行 `discovered\x1f<前缀>` / `cursor\x1f<前缀>\x1f<token>` / `listed\x1f<前缀>\x1f<起始 token>\x1f<结束 token>`。每个目录自己的那一行只出现一次；`listed` 是引用同一个目录的附加行，每个「已经列过、对象还没检查完」的页一行。文件里先是队列里的目录，然后是每个在途目录和它的 `listed` 行。字段转义规则不变。旧格式的 `done` 行解析报错，不做兼容。
  - **"完成"的语义**：不变（整页对象数登记、`Terminal` 的 defer、list-only 分类即终态）。做完的目录立刻从进度表删除。
  - **顺序不变量**：① 子目录先入队，再登记这一页（没有对象的页登记那一刻就完成）；② 取出即登记，`Queue.Pop` 的回调在队列锁内执行，锁的顺序固定为先队列、后进度表；③ 一次快照的顺序是锁队列、复制进度表、`Output.FlushAndSync`、写 `journal.txt.tmp`、fsync、改名覆盖 `journal.txt`、fsync 目录、解锁；④ `journalRun.Stop()` 在 `out.Close()` 之前；⑤ `list_type=2` 时快照循环和列举 worker 都在种子之后启动，第一份快照同步写。每条后面写明违反的后果。
  - **checkpoint 时机**：种子之后立刻一份（同步），之后每 `journal_checkpoint_interval_sec` 秒一份（默认 3600），结束时一份。扫描正常结束时 `journal.txt` 是空文件。
  - **出错**：快照失败只记日志，上一份保留，扫描继续。`journal.txt.tmp` 被杀时会留下半个，下一次快照覆盖它。
  - **内存**：进度表只放已取出没做完的目录；`listedPages` 只放被杀时已列未完的页。两者都不随桶的规模增长。队列本身的内存不在其内。
  - **恢复**：`seedFromJournal` 逐行读，不建全量表。任何读错误（坏行、残行、空文件、打不开）都什么都不扫、退出码 1、不写快照，原来的文件保持不动。页的边界对得上（起始 token 和结束 token 都相同）的页跳过子目录；`max_keys`、`list_api_version` 和上一轮不同，或者两次运行之间桶里有增删，页的边界就变了，对不上的页子目录照常入队，只会重复，不会漏。
  - **验收标准**：列出钉住这些规则的测试名（从 Task 1 到 Task 6 的测试里挑）。
- [ ] **Step 3: 改 `AGENTS.md` §5、§6、§9.1**

- §5 的 `-resume-journal` 说明：和 `main.go` 里的帮助文字一致。
- §5 配置表 `journal_checkpoint_interval_sec` 行：补「每份快照把所有未完成的目录整体重写一遍并 fsync。间隔越小，被杀后重做越少，写盘越多」。
- §6 输出文件表：`journal.txt` 行改成新格式（三种行、覆盖式、每个目录自己的那一行只出现一次、`listed` 是附加行、正常结束是空文件）；新增一行 `journal.txt.tmp`：只在写快照的时候存在，被杀会留下半个，下次快照覆盖。
- §9.1：N1 里的 `FlushAndWait` 改成 `FlushAndSync`；N2 按新设计重写（进度表只放在途目录，内存不随一轮做过多少目录增长）；新增一条：**队列放到盘上是预留的优化，这次没做**。做法和代价见 `docs/superpowers/specs/2026-11-28-overwrite-journal-snapshot-design.md` §7。

- [ ] **Step 4: 重写 `AGENTS.md` §8**

整章按新设计重写，保持「平实语言、带具体例子」的写法。小节和要点:

1. **要解决的问题**：保留现有内容，加一句整机断电也要能续跑。
2. **一个目录只有三个去处**：队列、进度表、做完。页「处理完」的定义不变（全部对象检查完，子目录不算）。列举不等检查。
3. **三种行的含义**：表格三行（`discovered`、`cursor`、`listed`），各写含义和续跑时怎么处理。说明一个目录会出现在多行里：自己的那一行，加 0 到两三行 `listed`。用 spec §4 的例子（`a/`、`b/` 在队列，`c/` 的游标是 `T1`、已列从 `T1` 到 `T2`、从 `T2` 到 `T3` 两页）。
4. **什么时候写、每次写什么**：三个时机；每次写的是完整状态；顺序为什么是「先复制进度表、再刷结果文件并 fsync、最后写文件」。
5. **续跑时会重做什么**：表格，行是 spec §5.6 的五种被杀时刻（含整机断电）。
6. **续跑时子目录不会被列两遍**：为什么需要 `listed`（游标那一页不一定是被杀前列过的，所以不能一律跳过）、为什么要比结束 token（页的边界往后挪时，尾巴上的子目录上一轮没列过，只按起始 token 认页会把它们跳过）、小表有多大（被杀时已列未完的页，通常几十条）、重列那一页上的对象仍会再检查一遍。
7. **读不了的时候**：坏行、残行、空文件都报错，什么都不扫，文件不动；续跑要用相同的 `max_keys` 和 `list_api_version`。
8. **代价**：每份快照重写整个文件，1 亿目录约 2.4 GB、几秒（含 fsync）；写盘总量等于份数乘以大小；间隔是唯一的调节手段。
9. **一个例子**：把现在 8.7 的例子按新格式重写。11:00 的快照内容是（`a/` 已做完，不出现）：

   ```
   cursor\x1f\x1f<根前缀第 2 页的 token>
   cursor\x1fb%2F\x1fT1
   listed\x1fb%2F\x1fT1\x1fT2
   ```

- [ ] **Step 5: 改 `AGENTS.md` §7.5 冒烟步骤**

- `awk -F'\x1f' ... | uniq -c` 下面的期望改成：只有 `discovered`、`cursor`、`listed` 三种行，没有 `done`。
- 「续跑轮自己写新 journal（终态全 done……）」改成：续跑轮扫完后它自己的 `journal.txt` 是空文件。
- 把「2026-11-05 实跑通过」的措辞改成：步骤按覆盖式快照改写；在本地 minio 上的重跑待做，用假 S3 的等价端到端见 Task 8 的实跑记录。
- 注释里「默认 3600 秒」的说法已经是对的，不动。

- [ ] **Step 6: 改 `README.md` 和 `config.yaml`**

- `README.md` 配置表 `journal_checkpoint_interval_sec` 行：补「每份快照把所有未完成的目录整体重写一遍并 fsync；间隔越小重做越少、写盘越多」。示例配置里那一行的注释同样补一句。
- `README.md`「停止与断点续传」里 `list_type=2` 那一条补两句：`journal.txt` 是覆盖式快照，只有还没做完的目录；续跑要用和被杀那一轮相同的 `max_keys` 和 `list_api_version`。
- `config.yaml` 的 `journal_checkpoint_interval_sec` 注释补同样的两句。

- [ ] **Step 7: 核对**

Run: `git -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool grep -n -E 'FlushAndWait|CheckpointNow|appendJournalBatch|ReplayJournal|loadJournalForResume|SetResumed|pendingDiscovered|RecordSeed|AddDiscovered' -- 'chunked_check_tool/*.go' chunked_check_tool/AGENTS.md chunked_check_tool/README.md chunked_check_tool/config.yaml`
Expected: 没有输出（代码和这三份文档里都不剩旧名字；`docs/` 下的历史设计和计划文档不动）。

- [ ] **Step 8: 提交**

```bash
git -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool add chunked_check_tool/AGENTS.md chunked_check_tool/README.md chunked_check_tool/config.yaml
git -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool commit -m "docs: describe the snapshot journal" -m "AGENTS.md, README.md and config.yaml still described the append-only journal: three event kinds replayed last-wins, a full-table resume, CheckpointNow and no fsync. They now describe the overwrite snapshot: the three row kinds, the ordering rules, the fsync steps, the streaming resume with listed rows, what a resume redoes, and the cost of rewriting the whole file at every checkpoint. The queue-on-disk idea is recorded as a future optimization that was decided against for now."
```

---

### Task 8: 端到端验证（真实二进制，假 S3，`kill -9`）

单测证明不了「进程真的被杀之后还能续跑」。这一步用真实二进制走一遍完整的被杀、续跑流程。脚本和数据都放 `/tmp`，不进仓库。

**Files:**
- Create（临时，不提交）: `/tmp/cct-journal-e2e/` 下的假 S3 脚本、配置、日志。

**假 S3 的要求**（Python 3，`http.server`）:

- 只有一个桶 `bkt`。路径是 `/bkt` 的 GET 是 LIST（V2），支持 `prefix`、`continuation-token`、`delimiter=/`、`max-keys`，按 key 排序分页，截断的页带 `<NextContinuationToken>`。判断 LIST 看路径，不看有没有查询参数（SDK 给每个请求都带 `x-id=`）。
- 路径是 `/bkt/<key>` 的 GET 是读对象，返回对象内容。
- 每个 LIST 请求记一行「前缀、token」到日志，用来检查有没有目录被列了两遍。用 `ThreadingHTTPServer`，并把 `protocol_version` 设成 `"HTTP/1.1"`（响应要带 `Content-Length`），否则近万个请求要跑很久。
- 对象布局（让每一页里既有对象又有子目录，这样才会产生 `listed` 行）：根下 3000 个对象和 3000 个目录，名字在排序后交错：对象 `e0000-a`、目录 `e0000-b/`（里面一个对象 `obj`），然后 `e0001-a`、`e0001-b/`，依此类推到 `e2999`。共 6000 个对象，每个 100 字节随机内容。（不要用 `d*` 目录加 `k*` 对象：排序后所有目录排在所有对象前面，每一页里只有一种，全是子目录的页列完就算完成，不会产生 `listed` 行。）按本地假 S3 的速度，一轮完整扫描要好几秒，足够在中途杀掉；如果第一轮在 kill 之前就跑完了（`run.log` 里已经有汇总），把数据量加倍重来。

配置：`list_type: 2`、`list_api_version: 2`、`list_concurrency: 4`、`check_concurrency: 4`、`is_check: true`、`is_success_log: true`、`output_dir_timestamp: false`、`journal_checkpoint_interval_sec: 1`、`max_keys: 7`、`progress_interval: 100`，`output_dir` 指向 `/tmp/cct-journal-e2e/out`。工作目录也指到 `/tmp/cct-journal-e2e`。

- [ ] **Step 1: 准备**

```bash
/Users/gengyuanzhe/sdk/go1.27.1/bin/go build -o /tmp/cct-journal-e2e/chunked_check_tool .
```

启动假 S3，用 `curl` 或浏览器确认 `GET /bkt?list-type=2&delimiter=/&max-keys=7` 返回一页。

- [ ] **Step 2: 第一轮，跑到一半 `kill -9`**

启动二进制，2 秒后 `kill -9`。期望：退出码 137；`out/journal.txt` 存在且非空；每一行都是三种行之一，没有 `done`；行数大于 0。

- [ ] **Step 3: 第二轮，续跑，再 `kill -9`**

`-resume-journal /tmp/cct-journal-e2e/out/journal.txt`，启动 2.5 秒后 `kill -9`。期望同上。

- [ ] **Step 4: 第三轮，续跑到结束**

同样的命令，让它跑完。期望：退出码 0；`out/journal.txt` 是空文件（0 字节）；没有 `out/journal.txt.tmp`。

- [ ] **Step 5: 核对完整性**

三轮的结果都追加在同一个 `out/_unknown/ok_objects.txt` 里:

```bash
sort -u /tmp/cct-journal-e2e/out/_unknown/ok_objects.txt | wc -l
```

Expected: 6000，并且和假 S3 的全部 key 的集合逐个相同（去掉行首的 `bkt\x1f` 和转义）。`out/check_failed.txt`、`out/list_failed.txt` 为空。

- [ ] **Step 6: 核对没有目录被列两遍**

按假 S3 的 LIST 日志逐轮检查（每一轮启动前换一个日志文件）:

- 每一轮里，`e*-b/` 这些单页目录各被 LIST **一次**。
- 根前缀（空前缀）的 token 序列里没有重复的 token。
- 第二、三轮一开始，对快照里带 `cursor` 行的目录，第一次 LIST 用的就是行里的 token。

- [ ] **Step 7: 在 100 万个未完成目录上量一次快照**

生成一份 1,000,000 行的 `discovered` 快照（目录名 10 个字符，如 `d0000001/`），假 S3 对这些前缀返回空页。用它续跑，等 `run.log` 里出现第一行 `journal: snapshot`，记下 `bytes=` 和 `took=`，然后停掉进程。

Expected: `bytes=24000000`；`took` 远小于 5 秒。把数字按 10 倍外推到 1 亿，写进汇报。

- [ ] **Step 8: 把实跑记录写进 `AGENTS.md` §7.5 并提交**

在 §7.5 末尾加一段实跑记录：日期、步骤、上面的各项结果、100 万目录的快照耗时，以及一句「整机断电没有实跑，fsync 的顺序由单测钉住」。

```bash
git -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool add chunked_check_tool/AGENTS.md
git -C /Users/gengyuanzhe/code/S3/golang/chunked_check_tool commit -m "docs(agents): record the snapshot journal end-to-end run"
```

- [ ] **Step 9: 清理 `/tmp/cct-journal-e2e`，向用户汇报**

脚本和各轮的日志先留着，等这一步的审查结束再清理（审查者要读脚本和输出）。汇报里写明：做了什么、每项的结果、没验证的是什么（整机断电、私有存储上的表现）。不 push。
