# 删除 ListObjectsV2，列举只走 V1 — 设计

日期: 2026-11-30
状态: 已批准（用户 2026-11-30 确认："确认，开始吧"）

## 1. 背景

工具列举桶时有两条路，由配置项 `list_api_version` 选：

- V1（`ListObjects`）：用 marker 翻页，服务端在 `NextMarker` 里给出下一页从哪里开始。marker 是真实的 key（或目录名）。
- V2（`ListObjectsV2`）：用 continuation token 翻页。token 是服务端生成的不透明串。

默认值从 2026-09-06（`9e1d5f1`）起就是 V1，但 V2 的代码、配置项和两条路各自的测试一直都在。

用户 2026-11-30 决定只留 V1：工具是为了扫出有问题的数据，V1 够用，不需要支持两种模式。

和这个决定有关的事实：

- 根 `AGENTS.md` 记下的私有存储分页行为（截断的页一定带 `NextMarker`，分页出 bug 时目录的 `NextMarker` 少结尾 `/`）都是按 `NextMarker` 讲的。只有 V1 这条路把 `NextMarker` 当游标用。
- V2 在私有存储上没有任何实测记录。
- 仓库里对真 S3 的测试（`-run RealS3`）配的是 V2。V1 对真 S3 的覆盖只有 2026-11-30 的手工探测（本地 minio 和 AWS 上各跑了 V1/V2 × 编码开/关四种组合，结果一致）。

## 2. 目标与非目标

目标：

- LIST 只发 V1。
- 代码、配置、测试、文档里不再有 V2 的东西，也不再有 V2 的专有名词。
- 翻页的游标在代码和文档里统一叫 marker。

非目标：

- 不改任何文件格式。`list_failed.txt`、`journal.txt`、结果文件逐字节不变，只是文档里对「游标」这个字段的称呼变了。
- 不改 journal 的记录方式和恢复入口。
- 不加对旧 V2 文件的检测。
- 不改姊妹工具。

做错就算失败：

- 留下一个测不到任何东西的测试：原来的 V2 用例被机械地换成 V1。
- 丢掉唯一的覆盖：测的是两条路共有的行为，却被当成 V2 用例删掉了。
- journal 被杀后续跑的测试，假 S3 还按 V2 应答。

## 3. 方案比较

| 方案 | 做法 | 结论 |
|---|---|---|
| A | V2 整个删掉：代码、配置项、V2 的专有名词 | **采用** |
| B | 配置项留着，只接受 1，配 2 启动报错 | 不采用：留着一个只有一个合法值的配置项，等于给已经删掉的路径留一个守卫（根 `AGENTS.md` §4） |
| C | 代码都留着，只把默认值固定成 1 | 不采用：两条路的测试和各自的问题都还在，复杂度没有降 |

方案 A 里有两处是用户另外定的：

- **`startAfter` 参数删掉。** 它是 V2 才有的请求参数（`start-after`），V1 没有。工具一直传空串，V1 实现里「把 `startAfter` 和游标合成一个 marker」的三行是死的。
- **泛称的 `token` 改成 `marker`。** journal 的行格式说明、`list_failed.txt` 的字段说明、代码里的 `Token`、`initialToken` 等。它不是 V2 的 API 名字，但在只剩 V1 的代码里，它就是 marker。

## 4. 设计

### 4.1 正式代码

- `s3client.go`
  - `listPageOnce` 只剩 V1 那一段，不再按配置分支。
  - `awsS3API` 接口去掉 `ListObjectsV2`。
  - `S3API.ListPage` 和 `listPageOnce` 去掉 `startAfter` 参数，游标参数改名 `marker`：`ListPage(ctx, prefix, marker, delim, maxKeys)`。返回的 `next` 是下一页的 marker，最后一页是空串。
  - 注释里讲 V2 的地方改掉：`FetchOwner`、V2 的 token 不解码、「V2 (default)」（这句从 2026-09-06 起就是错的）。
- `config.go`：删 `ListAPIVersion` 字段和它的默认值回填。
- `main.go`：配置快照不再打 `list_api_version` 那一行；`-resume-list` 的帮助文本里 `prefix<US>token` 改成 `prefix<US>marker`。
- `mpoffset.go`：注释里的 `ListObjects / ListObjectsV2` 改成 `ListObjects`。
- `delim` 参数留着。它不是 V2 的东西（不变量 9）。

V1 请求在 wire 上有 `marker`、`prefix`、`delimiter`、`max-keys`，开了 `encoding_type_url` 时还有 `encoding-type`。V2 才有的 `list-type=2`、`continuation-token`、`fetch-owner`、`start-after` 不会再出现。

### 4.2 测试：逐个用例的去留

用户要求：不要把 V2 的用例直接改成 V1，先看它和 V1 的用例是否重复。逐个看的结果分三类。

**第一类：纯测 V2 场景，删。V1 这条路上没有这个行为。**

| 用例 | 它测什么 | 为什么删 |
|---|---|---|
| `TestListPageV2_Regression` | V2 被调用、token 回传、`NextContinuationToken` 当游标 | 是 `TestListPageV1_UsesMarkerAndNextMarker` 的镜像 |
| `TestListPageV2_SetsFetchOwner` | V2 请求必须带 `FetchOwner` | V1 没有这个参数 |
| `TestListPage_V2TokenVerbatim` | token 不解码 | V1 的游标是真实 key，必须解码；`TestListPage_V1DecodesNextMarker` 钉的是相反的行为 |
| `TestListPage_EncodingTypeOnRequest` 的 V2 半段 | 请求带 `EncodingType=url` | V1 半段在同一个用例里，断言相同 |
| `TestListPage_DebugLogEmitsReqRespLines` 的 V2 半段 | `list-page req` / `list-page resp` 两行 | 同上 |

**第二类：写的是 V2，测的却是两条路共有的代码，V1 一侧没有同样的断言。不能删，切到 V1。**

| 用例 | 它测什么 |
|---|---|
| `TestListPage_DecodesKeysAndPrefixes` | key 和公共前缀在出口被解码 |
| `TestListPage_NoDecodeWithoutEncoding` | `encoding_type_url` 关时不转义 |
| `TestListPage_WireDecodeFailureWarns` | 解码失败时保留原值，只告警一次 |
| `TestListPage_DebugLogEmitsErrLine` | LIST 出错时的 `list-page err` 行 |
| `TestListPagePopulatesOwnerID` | 响应里的 owner 被抄进 `ObjectInfo` |
| `TestAWSListLargeOffsetETag` | 110 KB 的 ETag 经 SDK 往返不截断。它直接调 SDK 的 `ListObjectsV2`，换成工具实际走的 `ListObjects`，否则钉的不是工具走的那条路 |

`TestListPage_NoDecodeWithoutEncoding` 切到 V1 后，`next` 的断言跟着变：V1 没有 `NextMarker` 时用最后一个 key 当游标，所以 `next` 等于原样的 `literal%2Bplus.txt`。

**第三类：用例本身和 V1/V2 无关，只是配置里写死了 2。用例不动，去掉那一项。**

failover 的三个用例、`TestListPageShortBucketName`、`TestMpOffsetHeaderListOnly`、`TestRunEndToEnd_smoke`（连同环境变量 `S3_LIST_API_VERSION`）、`main_test.go` 和 `main_backup_test.go` 里的 check-file / backup-file 用例、`real_s3_test.go` 的 `config()`。

### 4.3 两个假 S3

`main_journal_test.go` 的 `fakeListS3` 和 `journal_kill_test.go` 的 `killS3` 是按 V2 应答的：读 `continuation-token`，回 `<NextContinuationToken>`。它们测的是 journal，和用哪种 LIST 无关，但必须按工具现在说的协议应答，否则测试跑不通。

- `fakeListS3`：改读 `marker`。它的页都是完整的一页，断言不变。
- `killS3`：改读 `marker`、回 `<NextMarker>`。它原来的游标是「条目的下标」，现在 marker 是「上一页最后一个条目的名字」。`tokenOfPage` / `pageOfToken` 这两个换算函数按新含义重写，用例的断言逻辑不变。
- `journal_kill_test.go:490` 断言每个 LIST 带 `list-type=2`，改成断言不带 `list-type`、带 `marker`。这条断言先改，测试变红，再改实现。

### 4.4 一并清掉的 V2 残留

- 假服务器响应里的 `<KeyCount>`（V2 响应才有的元素）。
- 常量名 `listXMLV2Empty`。
- `real_s3_test.go` 的两个辅助函数 `countObjects`、`wireKeys`：它们直接调 SDK 的 `ListObjectsV2`，改成 V1。`wireKeys` 带着 `encoding-type=url` 列举，翻页的 marker 要先解码再回传。

### 4.5 名字

改成 V1 的词：

- `continuationToken` → `marker`：`ListPage`、`listPageOnce`、`Output.WriteListFailed` 的参数，`Lister.processPrefix` 的局部变量。
- `FakeS3.NextContinuationToken` → `NextMarker`。
- 泛称的 `token` → `marker`，范围是：
  - `journal.go`：`journalEvent.Token`、`journalInFlight.Token`、`baseToken`、`startTokens`、`nextTokens`、`RegisterPage` 的 `startToken` / `nextToken`、方法 `continuation()`（改叫 `resumeMarker()`）。
  - `lister.go`：`SeedWithToken` → `SeedWithMarker`、`splitQueueItem` 的返回值、`processPrefix` 的 `initialToken`、`recordListFailure`、`checkShortResponse`。
  - `output.go`：`WriteShortResponseWarning` 的参数和日志字段。
  - `resume_list.go`：`resumeEntry.token`。
  - 测试里对应的标识符、4 个测试名（`TestTrackerPageStartsWithTheStartToken`、`TestSnapshotEmitsCursorWithPipeOrNewlineToken`、`TestListerListedPageNeedsTheExactToken`、`TestWriteListFailedTokenFormat`）、`killBucket` 的两个换算函数。

不动：

- `v1` 前缀的名字：`fakeCore` 的 `v1Calls` / `v1Result` / `v1Obj`、`TestListPageV1_*`、文件名 `s3client_v1_test.go`。它们不是 V2 的词，只是 V2 没了以后显得多余。
- `ListPage` 返回值的名字 `next`，`journalPageID` 的 `start` / `next`，`journalListedPage` 的 `Start` / `Next`。它们不含 V2 的词。

### 4.6 文档

改：

- `AGENTS.md`：不变量 12 从「V1/V2 对调用方透明」改写成只讲 V1 的 marker 翻页；不变量 3 去掉 `FetchOwner`；不变量 1a、9、22、26 和配置表、文件表里讲 V2 的句子；§8 整章和 §7.3、§7.5 的操作步骤里的 `token` 改成 marker；§8.6「对服务端的一个要求」简化成一句（marker 是真实 key，同一个页边界返回的 marker 天然相同）；不变量 20 的验收清单里 4 个改了名的测试。
- `README.md`：配置示例、配置表、`-resume-list`、`list_failed.txt`、断点续传各处。
- `requirement.md`：一处 `key/prefix/token/ETag`。
- 根 `AGENTS.md` §4 的「涉及分页、编码、token 的改动」：这是几个工具共用的泛称，改成中性的「游标」（我的决定，不是 V1 专有）。

不改：

- `AGENTS.md` §7.5 里 2026-11-28 的实跑记录。它记的是当时的一次实跑，用的就是 V2 的假 S3 和 `list_api_version: 2`，改掉就不是那次记录了。
- `docs/superpowers/specs/` 下已有的设计文档。

### 4.7 对外可见的变化

- 配置文件里的 `list_api_version` 不再被读取，写了也被忽略，不报错。run.log 的配置快照里少这一行。
- `list_failed.log` 里短响应告警的字段 `token=` 改名 `marker=`。
- journal 行解析出错时的错误信息里，`token` 这个词变成 `marker`。
- 4 个测试改了名。

### 4.8 代价和风险

- **旧版本按 V2 跑出来的 `journal.txt` 和 `list_failed.txt` 不能续跑。** 里面的 token 会被当成 marker 发出去，服务端从错的位置开始列，中间可能静默漏掉一段对象，不报错。不加检测（根 `AGENTS.md` §4），有这样的文件只能丢掉重扫。
- **以后要用 V2 只能从提交历史里找回来。**
- **私有存储上 V1 的 owner 没有核实过。** V1 响应自带 owner，没有开关。如果私有存储的 V1 不返回 `Owner.ID`，所有结果会落到 `_unknown/`。上生产后看一眼结果文件是不是落在 owner 目录下。

## 5. 提交拆分

两个提交，每个提交之后 `go test -race ./...` 都是绿的。

1. **删 V2。** 正式代码、配置项、`startAfter` 参数、V2 的专有名词（`continuationToken`、`NextContinuationToken`）、4.2 和 4.3 的测试改动、4.4 的残留，以及文档里讲 V2 的句子。做完这一个，代码和文档里没有任何 V2 的专有名词，只剩泛称的 `token`。
2. **游标改叫 marker。** 4.5 里泛称 `token` 的那部分，代码、测试、文档一起。纯改名，行为不变，diff 大。

## 6. 验证

- `go test -race ./...`，包括真实 `SIGKILL` 的 journal 测试（它的假 S3 已经改成 V1）。
- `go vet`；`gofmt -l` 只查改过的文件。
- 搜残留：`ListObjectsV2|ListAPIVersion|list_api_version|ContinuationToken|continuationToken|startAfter|FetchOwner` 在 `*.go`、`AGENTS.md`、`README.md`、`requirement.md` 里应为零；`token` 只剩 §7.5 的实跑记录。
- 本地 minio 上跑 `-run RealS3`（另起端口，不碰已有的三个实例）。这是仓库里的真 S3 测试第一次走 V1。原有的 `TestRowsFeedBackRealS3` 和 `TestBackupRelayRealS3` 一页就列完，所以另加 `TestScanPagesWithV1RealS3`：`max_keys=1`，在真 S3 上逐页翻完一个前缀，`encoding_type_url` 开和关各一次。
- 私有存储上的冒烟要用户来跑：确认能翻完整个桶、结果落在 owner 目录下。

## 7. 留给执行者的

- 改名的逐行处理。
- `killS3` 两个换算函数的具体写法。
- 每个提交内部先改哪个文件。
