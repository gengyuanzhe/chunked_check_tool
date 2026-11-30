# 删除 ListObjectsV2 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 扫描的 LIST 只发 V1（`ListObjects` + marker 翻页），代码、配置、测试、文档里不再有 V2 的东西和 V2 的专有名词，游标统一叫 marker。

**Architecture:** `listPageOnce` 只剩 V1 那一段，`awsS3API` 去掉 `ListObjectsV2`，`Config` 去掉 `ListAPIVersion`。测试按「纯 V2 场景删、共有行为留并切到 V1、只写死配置的去掉那一项」处理；两个按 V2 应答的假 S3 改成按 V1 应答。先删 V2（提交 1），再把游标的泛称 `token` 改成 `marker`（提交 2），最后在本地 minio 上跑一次真 S3 测试。

**Tech Stack:** Go 1.27，`github.com/aws/aws-sdk-go-v2`，标准库 `net/http/httptest`。

**Spec:** `docs/superpowers/specs/2026-11-30-remove-list-objects-v2-design.md`（已批准）。先读 spec §4.2（测试去留）和 §4.5（名字）。

## Global Constraints

- 直接在 `main` 上提交，不开分支，不 push。提交信息用英文，写清为什么改、改了什么、怎么验证的。不带 `Co-authored-by` 行。
- 所有命令在 `chunked_check_tool/`（包目录）下执行，go 用绝对路径：
  - 单个测试：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run '<Name>' -count=1 .`
  - 全量带竞态检测：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race -count=1 ./...`（基线：通过，约 9 秒）
- gofmt 的基线（2026-11-30 改动前）：`checker_test.go`、`resume_list.go`、`s3client.go`、`s3client_v1_test.go`、`stats.go` 不干净。旧偏差不顺手修，也不新增：
  - `s3client.go` 只剩第 15 行附近的 import 对齐和第 920 行附近的注释两处；
  - `s3client_v1_test.go` 的旧偏差全在这次要改的行上，改完应干净；
  - `resume_list.go` 只剩第 17 行注释一处；
  - 其余改过的 `.go` 文件 `gofmt -l` 不输出文件名。永远不跑不带参数的 `go fmt`。
- 不做兼容：不加对 `list_api_version` 的检测，不加对旧 V2 文件（`journal.txt`、`list_failed.txt`）的检测。
- 文件格式不变：`list_failed.txt`、`journal.txt`、结果文件逐字节不变。
- 历史不改：`AGENTS.md` §7.5 里 2026-11-28 的实跑记录（「实跑记录（2026-11-28，真实二进制 + 假 S3 …」那一段，到「仓库里的版本」之前）和 `docs/superpowers/specs/` 下已有的文档。
- `v1` 前缀的名字不动（`fakeCore` 的 `v1Calls` / `v1Result` / `v1Obj` / `lastV1*`、`TestListPageV1_*`、文件名 `s3client_v1_test.go`）。`ListPage` 返回值 `next`、`journalPageID` 的 `start` / `next`、`journalListedPage` 的 `Start` / `Next` 不动。
- 文档里一句话同时讲 V2 和游标时，提交 1 重写它就直接用最终说法（marker），同一行不留到提交 2 再改一次。
- 代码注释用英文，文档用平实的中文。

## Review Focus

spec 隐含、容易漏测的情况，每条钉进所属任务：

1. **wire 上的请求到底是不是 V1**：不能带 `list-type`、`continuation-token`、`fetch-owner`、`start-after`，第二页的 `marker` 是第一页的 `NextMarker` → Task 1 `TestListPageSendsOnlyTheV1Request`。
2. **V1 响应里的 owner 被抄出来**（没有 `FetchOwner` 可依赖）→ Task 1 `TestListPagePopulatesOwnerID`（切到 V1）。
3. **开着 `encoding_type_url` 时，`NextMarker` 解码后再回传** → 已有 `TestListPage_V1DecodesNextMarker`、`TestListPage_V1FallbackKeyDecoded`，Task 1 不动它们。
4. **被杀后用 V1 的 marker 续列，子目录不列两遍** → Task 1 `TestJournalScanSurvivesKillAndResumesToEnd`（假 S3 改成 V1）。
5. **真 S3 上 V1 多页完整**：仓库里的真 S3 测试以前走的是 V2，而且 `TestRowsFeedBackRealS3` 只有 5 个对象、一页就列完，从不翻页 → Task 3 新加 `TestScanPagesWithV1RealS3`（执行时发现本条原先没有测试覆盖，见 Task 3）。

有一条 spec 明确决定不处理，所以不写测试：旧版本按 V2 跑出来的 `journal.txt` / `list_failed.txt` 被喂给新版本，游标被当成 marker、可能静默漏一段（spec §4.8）。

---

### Task 0: 提交设计文档和计划

**Files:**
- Create: `docs/superpowers/specs/2026-11-30-remove-list-objects-v2-design.md`（已写，状态已改为已批准）
- Create: `docs/superpowers/plans/2026-11-30-remove-list-objects-v2.md`（本文件）

- [ ] **Step 1: 提交两个文档**

```bash
git add docs/superpowers/specs/2026-11-30-remove-list-objects-v2-design.md docs/superpowers/plans/2026-11-30-remove-list-objects-v2.md
git commit -m "docs(list): design and plan for dropping ListObjectsV2"
```

---

### Task 1: 删 V2

**Files:**
- Modify: `s3client.go:26-60`（`ObjectInfo`、`S3API` 注释）、`s3client.go:106-118`（`S3API` 接口）、`s3client.go:185-200`（`awsS3API`）、`s3client.go:257-268`（`wireDecoder` 注释）、`s3client.go:307-511`（`ListPage`、`listResult`、`listPageOnce`）
- Modify: `config.go:35`、`config.go:152-154`；`main.go:117`；`mpoffset.go:33`
- Modify: `lister.go:78-91`（`SeedWithToken` 的注释）、`lister.go:165-177`、`lister.go:199`、`lister.go:227-230`、`lister.go:274`；`output.go:821-836`（`WriteListFailed`）
- Test: `journal_kill_test.go`、`main_journal_test.go`、`s3client_v1_test.go`、`s3client_test.go`、`mpoffset_test.go`、`fakes3_test.go`、`main_test.go`、`main_backup_test.go`、`real_s3_test.go`，以及各处替身的 `ListPage` 签名（`lister_test.go`、`journal_test.go`）
- Docs: `AGENTS.md`、`README.md`

**Interfaces:**
- Produces（提交 2 依赖）：
  - `S3API.ListPage(ctx context.Context, prefix, marker string, delim bool, maxKeys int) ([]ObjectInfo, []string, string, error)`，返回的 `next` 是下一页的 marker，最后一页是 `""`
  - `func (c *S3Client) listPageOnce(ctx context.Context, prefix, marker, delimiter string, maxKeys int) (listResult, error)`
  - `awsS3API` 没有 `ListObjectsV2`；`Config` 没有 `ListAPIVersion`
  - `FakeS3.NextMarker string`
  - `Lister.processPrefix(prefix string, initialMarker string, objCh chan<- VerifyTask, s3 S3API, onObject func())`
  - `Output.WriteListFailed(prefix, marker string)`
  - `killBucket.markerOfPage(page int) string`、`killBucket.pageOfMarker(marker string) int`

- [ ] **Step 1: 把 `journal_kill_test.go` 的假 S3 改成按 V1 应答**

`killBucket` 的根条目按 key 排序是 `e00000-a`、`e00000-b/`、`e00001-a`、`e00001-b/`……，条目号 e 偶数是 `e%05d-a`，奇数是 `e%05d-b/`（编号都是 `e/2`）。页 p 覆盖条目 `[p*maxKeys, min((p+1)*maxKeys, 2*pairs))`。

- 新增 `entryName(e int) string`：条目 e 的名字。
- `tokenOfPage` / `pageOfToken` 换成 `markerOfPage(page int) string`（页 p 的请求带的 marker：p 为 0 是 `""`，否则是条目 `p*maxKeys-1` 的名字）和 `pageOfMarker(marker string) int`（它的逆：`""` 是 0，否则「条目号 + 1」除以 `maxKeys`）。
- 新增 `startEntry(marker string) int`：排在 marker 之后的第一个条目号，`""` 是 0。
- `listXML(prefix, marker string)`：根页用 `startEntry` 得到起点；截断时回 `<NextMarker>`，值是条目 `end-1` 的名字（`<NextContinuationToken>` 不再出现）。
- `killRequest.token` 改叫 `marker`；`handle` 读 `q.Get("marker")`，`holdListAt` 的判断用 `startEntry`。

断言只改一处：`checkRequests` 里 `req.listType != "2"` 改成 `req.listType != ""`，错误信息写 `want no list-type (V1), / and %d`。其余断言的逻辑不变：`b.tokenOfPage(page+1) == ev.Next` 在 V1 下仍然成立（页 page 的 `NextMarker` 就是页 page+1 的请求 marker）。

- [ ] **Step 2: 把 `main_journal_test.go` 的假 S3 改成按 V1 应答**

`fakeListS3` 的 handler 里 `q.Get("continuation-token")` 改成 `q.Get("marker")`；文件头注释的「LIST (V2, delimiter "/")」改成「LIST (V1, delimiter "/")」。`pages` 的键 `"b/|B1"` 不变，B1 现在是 marker。

- [ ] **Step 3: 跑这两个测试，确认它们失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run 'TestJournalScanSurvivesKillAndResumesToEnd|TestRunResumeJournalListsOnlyWhatTheSnapshotSays' -count=1 .`
Expected: FAIL。工具还在发 V2 请求，假 S3 读不到 `marker`（`killS3` 的请求断言报 `list-type="2"`）。

- [ ] **Step 4: 写 wire 级的 V1 请求测试，确认它失败**

在 `s3client_test.go` 加 `TestListPageSendsOnlyTheV1Request`：`httptest` 服务器记下每个请求的 query，第一页回 `<IsTruncated>true</IsTruncated>` 和 `<NextMarker>dir/</NextMarker>`，第二页回 `<IsTruncated>false</IsTruncated>`。用 `NewAWSClient` + `NewS3Client(client, "bkt", NewStats(), nil, -1, &Config{})` 列两页。断言：

```go
for _, q := range queries {
    for _, v2Param := range []string{"list-type", "continuation-token", "fetch-owner", "start-after"} {
        if q.Has(v2Param) {
            t.Errorf("a LIST request carries %s: %s", v2Param, q)
        }
    }
}
if got := queries[0].Get("marker"); got != "" {
    t.Errorf("first page marker = %q, want none", got)
}
if got := queries[1].Get("marker"); got != "dir/" {
    t.Errorf("second page marker = %q, want the first page's NextMarker", got)
}
```

这一步先用现在的签名 `ListPage(ctx, "", "", marker, true, 1000)` 写。假服务器 XML 用 V1 的形态：有 `<Delimiter>/</Delimiter>`，没有 `<KeyCount>`。

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -run TestListPageSendsOnlyTheV1Request -count=1 .`
Expected: FAIL，报 `a LIST request carries list-type`。

- [ ] **Step 5: 改正式代码**

- `s3client.go`
  - `listPageOnce`：去掉 `if c.cfg != nil && c.cfg.ListAPIVersion == 1 { … }` 和它后面的整段 V2 代码，V1 那一段成为函数体（少一层缩进）。签名改成 Interfaces 里的样子；原来 `marker := startAfter; if continuationToken != "" { marker = continuationToken }` 三行删掉，直接用参数 `marker`。注释「matching V2's behavior when NextContinuationToken is empty on a truncated response」改成只说本工具的行为（回退到 `""`，调用方停止）。
  - `awsS3API` 删 `ListObjectsV2` 一行，注释里的「verify the V1/V2 dispatch」改成「verify the cursor」。
  - `S3API` 接口和它的注释：`ListPage` 去掉 `startAfter`，游标参数叫 `marker`；注释改写成「一次 `ListObjects`（V1）请求；返回下一页的 marker」。
  - `ObjectInfo` 的注释去掉「V2 requests set FetchOwner」那句，改成 V1 响应自带 owner。
  - `wireDecoder` 的注释去掉「The V2 continuation token is deliberately NOT decoded」那一段。
  - `listResult` 的注释去掉 V1/V2 的说法。
- `config.go`：删 `ListAPIVersion` 字段和 `if cfg.ListAPIVersion == 0 { cfg.ListAPIVersion = 1 }`。
- `main.go`：删 `fmt.Fprintf(w, "    list_api_version: %d\n", cfg.ListAPIVersion)`。
- `mpoffset.go:33`：「ListObjects / ListObjectsV2 calls only」改成「ListObjects calls only」。
- `lister.go`：`processPrefix` 的参数 `initialToken` 改叫 `initialMarker`，局部变量 `continuationToken` 改叫 `marker`；`SeedWithToken` 的注释里「initial continuation token」改成「initial marker」。`SeedWithToken` 这个名字留到提交 2。
- `output.go`：`WriteListFailed(prefix, marker string)`，注释里的 `continuationToken` / `Token` 跟着改。

- [ ] **Step 6: 按 spec §4.2 处理 `s3client.go` 的单元测试（`s3client_v1_test.go`、`s3client_test.go`、`mpoffset_test.go`、`fakes3_test.go`）**

- `fakeCore`：删 `v2Calls`、`lastV2Bucket`、`lastV2Marker`、`lastV2FetchOwner`、`lastV2Encoding`、`v2Result`、`ListObjectsV2` 方法和 `v2Obj`。`wireCfg(v int, encoding bool)` 改成 `wireCfg(encoding bool)`。
- 删：`TestListPageV2_Regression`、`TestListPageV2_SetsFetchOwner`、`TestListPage_V2TokenVerbatim`；`TestListPage_EncodingTypeOnRequest` 的 `core2` / `c2` 半段；`TestListPage_DebugLogEmitsReqRespLines` 的 `core2` / `w2` / `c2` 半段。
- 留并切到 V1（`v2Result: &s3.ListObjectsV2Output{…}` 换成 `v1Result: &s3.ListObjectsOutput{…}`，`v2Obj` 换成 `v1Obj`，`wireCfg(2, …)` 换成 `wireCfg(…)`）：`TestListPage_DecodesKeysAndPrefixes`、`TestListPage_NoDecodeWithoutEncoding`、`TestListPage_WireDecodeFailureWarns`、`TestListPage_DebugLogEmitsErrLine`（断言里的 `api=v2` 改成 `api=v1`）。
- `TestListPage_NoDecodeWithoutEncoding` 的结果里加 `IsTruncated: aws.Bool(true)`，`NextContinuationToken` 那行删掉；断言 `next != "tok"` 改成 `next != "literal%2Bplus.txt"`（V1 没有 `NextMarker` 时用最后一个 key 当游标，编码关着所以原样）。
- `TestListPageV1_UsesMarkerAndNextMarker`：删 `core.v2Calls != 0` 的断言；`ListPage` 的调用去掉 `startAfter` 那个实参，注释「First call: startAfter="seed-key"…」改成「marker is passed to the request as is」。`TestListPageV1_LastKeyFallback`、`TestListPageV1_NotTruncated` 只改调用。
- `s3client_test.go`：`TestListPagePopulatesOwnerID` 切到 `v1Result`；`FakeS3.NextContinuationToken` 改叫 `NextMarker`（`TestFakeS3ListPage`、`TestFakeS3FailNextRetry` 跟着改）；failover 三个用例和 `TestListPageShortBucketName` 去掉 `ListAPIVersion: 2`；假服务器 XML 里的 `<KeyCount>1</KeyCount>` 删掉。Step 4 的新测试改成 5 个参数的调用。
- `mpoffset_test.go`：`listXMLV2Empty` 改叫 `listXMLEmpty`，XML 里删 `<KeyCount>0</KeyCount>`；`TestMpOffsetHeaderListOnly` 两处去掉 `ListAPIVersion: 2`；`TestAWSListLargeOffsetETag` 里 `client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{…})` 改成 `client.ListObjects(ctx, &s3.ListObjectsInput{…})`，XML 里删 `<KeyCount>1</KeyCount>`，注释「The aws SDK emits list-type=2 …」删掉。

- [ ] **Step 7: 其余测试去掉 `ListAPIVersion` / `list_api_version`**

- `main_test.go`：`TestRunEndToEnd_smoke` 的配置串删掉 `"\nlist_api_version: " + envOr("S3_LIST_API_VERSION", "2")`；`TestRunCheckFileDispatch` 的配置串删掉 `"list_api_version: 2\n"`；三个 `Config{…}` 里的 `ListAPIVersion: 2` 删掉。
- `main_backup_test.go`：一处配置串、三处 `Config{…}`。
- `journal_kill_test.go` 的 `writeKillConfig`：删 `list_api_version: 2` 一行。`main_journal_test.go` 的 `listingConfig` 同理。
- `real_s3_test.go`：`config()` 删 `ListAPIVersion: 2`；`countObjects` 用 `s3.ListObjectsInput` 翻页，`input.Marker = aws.ToString(out.Contents[len(out.Contents)-1].Key)`；`wireKeys` 用 `s3.ListObjectsInput{…, EncodingType: types.EncodingTypeUrl}`，每个 key 解码后记住最后一个原始名字，翻页时 `input.Marker` 传它。
- 各处替身的 `ListPage` 签名去掉 `startAfter` 形参（`fakes3_test.go`、`lister_test.go` 的 `scriptedS3`、`journal_test.go` 的 `blockingListS3` / `slowEmptyPageS3` / `perPrefixCountingS3`）和它们的调用点。

- [ ] **Step 8: 全量测试、vet、gofmt**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race -count=1 ./...`
Expected: `ok  	chunked_check_tool	<约 9 秒>`

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go vet ./... && /Users/gengyuanzhe/sdk/go1.27.1/bin/gofmt -l *.go`
Expected: vet 无输出；gofmt 只列出 `checker_test.go`、`resume_list.go`、`s3client.go`、`stats.go`。再对 `s3client.go` 跑 `gofmt -d`，只应有 Global Constraints 里说的那两处旧偏差。

- [ ] **Step 9: 文档里讲 V2 的句子**

`AGENTS.md`（行号是改动前的）：

- 52：技术栈，只留 `s3.ListObjects`。
- 64：`s3client.go` 那一格，「按 `cfg.ListAPIVersion` 分派 V1/V2」「V2 NextContinuationToken 不透明 base64 不解码」去掉；「V1 NextMarker 与 Contents key 回退」改成「NextMarker 与 Contents key 回退」。
- 86（不变量 1a）：「LIST 请求（V1/V2、failover 重建的 client）」去掉 `V1/V2、`。
- 90（不变量 3）：括号里换成「V1 响应自带 owner，没有开关；`TestListPagePopulatesOwnerID` 是回归钉」。
- 95、230（`list_failed.txt`）：第二个字段的说明用最终说法，marker 是上一页的 `NextMarker`（第一页失败时为空）。
- 109（不变量 9）：「`startAfter`、`delim` 两个参数为此保留，工具侧恒传 `""` 和 `true`」改成「`delim` 参数为此保留，工具侧恒传 `true`」。
- 115（不变量 12）：整条重写成只讲 V1：`ListPage` 发一次 `ListObjects`，`marker` 参数进请求的 `Marker`，截断时 `next` 取 `NextMarker`，没有 `NextMarker` 时取最后一个 Contents key，两个来源都在出口解码；不截断时 `next` 为空。后半句关于 `context.Background()` 和超时的原文保留。
- 130（不变量 19）：「LIST 天然带 continuation token」改成「LIST 天然带 marker」。
- 147（不变量 20）：「V1 的 marker 是真实 key，天然成立；V2 的不透明 token 取决于服务端，不成立时也只是重复、不会漏」改成一句「marker 是真实 key，天然成立」；「续跑不检查 `max_keys`/`list_api_version` 是否和上一轮相同」去掉 `list_api_version`；「V1 的 NextMarker 是真实 key」去掉 `V1 的`。
- 153（不变量 22）、159、197：去掉 V2 `NextContinuationToken` 不解码的说法和「V1/V2 都带」；「V1 `NextMarker` 出口编码」去掉 `V1`。
- 167（不变量 26）：「V1 日志 `marker`，V2 日志 `startAfter` + `token`…」「V1 resp 的 `next` 是…，V2 resp 的 `next` 是…」改成只讲一种日志：req 行记 `marker`，resp 行的 `next` 是出口解码后的原始 key。
- 188：配置表删 `list_api_version` 一行。
- 867（§8.6）：「V2 的 token 是服务端生成的不透明串，这是服务端的性质，工具无法检查。不成立时每页都对不上，子目录照常入队，结果是重复，不是漏。」删掉，只留「marker 是真实 key，天然成立」。这一段其余的 `token` 留到提交 2。
- 886（§8.8）：「相同的 `max_keys` 和 `list_api_version`」去掉 `list_api_version`，后面「不同的话页的边界会变」照旧。

`README.md`：44（「从失败页的 continuation token 续页」用最终说法）、67 和 96（删 `list_api_version`）、105（去掉 V2 `NextContinuationToken` 的说法）、306（去掉 `list_api_version`）。

- [ ] **Step 10: 搜 V2 的残留**

Run: `grep -n -E 'ListObjectsV2|ListAPIVersion|list_api_version|ContinuationToken|continuationToken|startAfter|StartAfter|start-after|FetchOwner|list-type|KeyCount|S3_LIST_API_VERSION' *.go AGENTS.md README.md`
Expected: 没有 V2 的 API 名字和配置项。剩下的命中只能是 `AGENTS.md` §7.5 的历史实跑记录（`list_api_version: 2` 之类的描述）和不变量 9 里「没有 start-after 参数」这一句历史说明。

历史实跑记录一个字没动：`git diff -U0 AGENTS.md` 输出里每个 hunk 头的旧行号（`-` 那一侧）都不落在 711–725 之间；下面这条应无输出。

Run: `git diff -U0 AGENTS.md | grep -E '^@@ -(71[1-9]|72[0-5])( |,)'`
Expected: 无输出。

- [ ] **Step 11: 提交**

先 `git status --short`，确认列出的都是这个任务改的文件，再暂存。

```bash
git add -A
git commit -m "refactor(list): drop ListObjectsV2, the scan lists with V1 only"
```

提交信息正文写清：为什么（用户只要一条列举路径，V1 自 2026-09-06 起是默认值，V2 在私有存储上没有实测记录）；测试怎么处理的（5 处纯 V2 用例删、6 个共有行为的用例切到 V1，两个假 S3 改成按 V1 应答）；代价（旧版本按 V2 跑出的 `journal.txt` / `list_failed.txt` 不能续跑，不加检测）；验证（`go test -race`、vet、gofmt、`TestListPageSendsOnlyTheV1Request` 是新钉子）。

---

### Task 2: 游标改叫 marker

**Files:**
- Modify: `journal.go`、`journal_resume.go`、`lister.go`、`output.go:26`、`output.go:610-617`、`resume_list.go`、`main.go:23`、`main.go:328-346`
- Test: `journal_test.go`、`journal_checkpoint_test.go`、`journal_resume_test.go`、`journal_kill_test.go`、`main_journal_test.go`、`lister_test.go`、`resume_list_test.go`、`row_format_test.go`、`output_test.go`、`fakes3_test.go`
- Docs: `AGENTS.md`、`README.md`、`requirement.md:100`、`../AGENTS.md:29`

**Interfaces:**
- Consumes: Task 1 的 `ListPage(ctx, prefix, marker, delim, maxKeys)`、`processPrefix(prefix, initialMarker, …)`、`WriteListFailed(prefix, marker)`。
- Produces（纯改名，签名其余不变）：
  - `Lister.SeedWithMarker(prefix, marker string)`；`splitQueueItem(item string) (prefix, marker string)`；`Lister.recordListFailure(prefix, marker string, err error)`；`checkShortResponse(out *Output, prefix, marker string, entries int, truncated bool, maxKeys int32)`
  - `JournalTracker.StartPrefix(prefix, marker string)`；`JournalTracker.RegisterPage(prefix, startMarker string, objCount int, nextMarker string) int32`
  - `journalEvent.Marker string`；`journalInFlight.Marker string`；`journalPrefixState` 的 `baseMarker`、`startMarkers`、`nextMarkers`；方法 `continuation()` 改叫 `resumeMarker() string`
  - `formatJournalEvent(prefix, marker, next string, kind journalEventKind) string`；`parseJournalLine` 的局部变量和错误信息里的 `token` 改成 `marker`（`"%s line wants a prefix and a marker: %q"`、`"a start marker"`、`"an end marker"`）
  - `Output.WriteShortResponseWarning(prefix, marker string, returned, maxKeys int)`，日志字段名 `marker`
  - `resumeEntry{prefix, marker string}`

- [ ] **Step 1: 改正式代码里的名字**

按 Interfaces 改 `journal.go`、`journal_resume.go`、`lister.go`、`output.go`、`resume_list.go`、`main.go`（flag 帮助文本 `prefix<US>token` 改成 `prefix<US>marker`）。这些文件里的注释，凡是把游标叫 token 的，改成 marker；`continuation` 作为游标的说法也改成 marker。

- [ ] **Step 2: 改测试里的名字**

- 4 个测试改名：`TestTrackerPageStartsWithTheStartToken` → `TestTrackerPageStartsWithTheStartMarker`，`TestSnapshotEmitsCursorWithPipeOrNewlineToken` → `TestSnapshotEmitsCursorWithPipeOrNewlineMarker`，`TestListerListedPageNeedsTheExactToken` → `TestListerListedPageNeedsTheExactMarker`，`TestWriteListFailedTokenFormat` → `TestWriteListFailedMarkerFormat`。
- 断言错误文本的地方跟着改。先搜：`grep -n -E 'wants a prefix|a start token|an end token|"token"|token=' *_test.go`。
- 测试数据里的假值（`"abc123token"`、`"tokenX"`、`"tokenABC"` 等）改成 `marker` 字样；`row_format_test.go:140` 的用例名 `"token"` 改成 `"marker"`。
- `main_journal_test.go` 的 `pages` 键和 `lists` 的注释（`"prefix|token"`）改成 `"prefix|marker"`，键里的分隔符 `|` 不变。

- [ ] **Step 3: 全量测试、vet、gofmt**

同 Task 1 Step 8 的三条命令，期望相同。

- [ ] **Step 4: 文档**

- `AGENTS.md`：Global Constraints 说的历史实跑记录不动，其余的 `token` 改成 marker，包括 §6 文件表里 `journal.txt`、`list_failed.txt` 的行格式说明和 §8 整章。§8.3 的表头和例子不变（例子里是 `T1`、`T2` 这样的值，不是这个词）。不变量 20 的验收清单里 4 个测试用新名字。
- `README.md`：259、298 两处的字段说明，以及「停止与断点续传」一节。
- `requirement.md:100`：`key/prefix/token/ETag` → `key/prefix/marker/ETag`。
- `../AGENTS.md:29`：「涉及分页、编码、token 的改动」→「涉及分页、编码、游标的改动」。

- [ ] **Step 5: 搜残留**

Run: `grep -n -i -w -E 'token|tokens' *.go AGENTS.md README.md requirement.md ../AGENTS.md`
Expected: `*.go` 无输出；`AGENTS.md` 只剩 §7.5 的历史实跑记录；其余三个文件无输出。

Run: `grep -n -i 'continuation' *.go AGENTS.md README.md`
Expected: 只剩 `AGENTS.md` 历史实跑记录里的那一处。

- [ ] **Step 6: 提交**

先 `git status --short`，确认列出的都是这个任务改的文件，再暂存。

```bash
git add -A
git commit -m "refactor: call the page cursor a marker"
```

---

### Task 3: 本地 minio 上跑真 S3 测试

`TestRowsFeedBackRealS3` 和 `TestBackupRelayRealS3` 以前配的是 V2。这是它们第一次走 V1。两个测试没有设 `S3_ENDPOINT` 时跳过，所以要单独跑。

**Files:** 无（不产生提交；除非测试失败需要修，修了并进提交 2）

- [ ] **Step 1: 另起一个干净的 minio，不碰已经在跑的三个实例**

```bash
bash -c 'exec env MINIO_ROOT_USER=minioadmin MINIO_ROOT_PASSWORD=minioadmin123 /opt/homebrew/bin/minio server /tmp/cct-v1-only/data --address 127.0.0.1:9110 --console-address 127.0.0.1:9111 >> /tmp/cct-v1-only/minio.log 2>&1'
```

后台运行，先建目录 `/tmp/cct-v1-only`。9100 上的旧实例是坏的，19001、19098 不是这一轮起的，都不要动。

- [ ] **Step 2: 跑真 S3 测试**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -exec "env S3_ENDPOINT=127.0.0.1:9110 S3_AK=minioadmin S3_SK=minioadmin123" . -run RealS3 -count=1 -v`
Expected: `--- PASS: TestRowsFeedBackRealS3`、`--- PASS: TestBackupRelayRealS3`。

执行时更正：这一步原来写着「`TestRowsFeedBackRealS3` 的多页扫描用 V1 翻页」，那是错的——它的桶里只有 5 个对象，`max_keys` 是 1000，一页就列完，V2 时代也没翻过页。仓库里没有任何测试在真 S3 上翻页，所以加了 `TestScanPagesWithV1RealS3`（`real_s3_test.go`）：`max_keys=1`，每个条目都是页边界，对象名挑过一个带空格的目录和一个恰好排在它编码后名字之前的对象，`encoding_type_url` 开和关各扫一次。把实现改坏两处它都失败：marker 不解码就回传（30 秒看门狗报「同一页被反复列举」）、不读 `NextMarker`（0.07 秒）。

- [ ] **Step 3: 停 minio，确认 9110 没有监听**

停掉 Step 1 的后台任务。`lsof -nP -iTCP:9110 -sTCP:LISTEN` 无输出。数据目录 `/tmp/cct-v1-only` 我删不掉（`rm -rf` 被拒），结束时把路径和大小告诉用户。

- [ ] **Step 4: 汇报**

两个提交的 hash、`git rev-list --count origin/main..main` 的数字、真 S3 测试的结果、`/tmp/cct-v1-only` 的大小；提醒两件要用户做的事：私有存储上跑一次冒烟（能翻完整个桶、结果落在 owner 目录下而不是全在 `_unknown/`），以及旧版本按 V2 跑出来的 `journal.txt` / `list_failed.txt` 不能再续跑。
