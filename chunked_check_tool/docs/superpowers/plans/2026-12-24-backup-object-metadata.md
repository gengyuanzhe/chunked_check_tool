# 备份带上对象元数据 实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 备份一个对象时，把源对象的八项内容信息、标签和访问权限带到备份对象上；读不到标签或访问权限的对象记 `backup_failed.txt`、不备份字节。

**Architecture:** `S3API.HeadObject` 改返回一个 `ObjectHead`（ETag、大小、八项内容信息、标签个数）。备份时：HEAD 看到 `x-amz-tagging-count` 才读标签；读源对象的访问权限，留下应答正文的原始字节；上传请求带八项内容信息和标签、不带访问权限；ETag 比对通过后用 PutObjectAcl 把原始字节原样写到备份对象上。原始字节的拿和写用两个 per-call SDK 中间件。不做上传之后的读回核对。

**Tech Stack:** Go 1.27，aws-sdk-go-v2（core v1.48.0、service/s3 v1.114.10），smithy-go v1.28.9。

**Spec:** `../specs/2026-12-24-backup-object-metadata-design.md`

## Global Constraints

- 不新增配置项、汇总数字、结果文件；`backup_ok.txt`、`backup_failed.txt`、`mismatch.txt` 的行格式不变。
- 不做旧格式兼容，不加已删配置项的守卫（根 `AGENTS.md` §4）。
- 上传请求不带访问权限（`x-amz-acl`、`x-amz-grant-*`），不带 `x-amz-checksum-*`、`x-amz-trailer`、`Content-Encoding: aws-chunked`；`x-amz-content-sha256` 仍是 `UNSIGNED-PAYLOAD`（`withUnsignedPayload` 不动）。
- 新的请求函数不设自己的超时（不出现 `context.WithTimeout` / `WithDeadline`；`TestReadsCarryNoTimeoutOfTheirOwn` 会检查）。
- 请求失败原样返回，不重试、不换节点。只有节点出故障（没有应答或 5xx）才算失败，4xx 不算（`verdictFromErr`）；访问权限的应答正文为空也不算节点故障。
- 不做读回核对（设计文档第 6 节先不做）。
- 注释别写太多：每个函数一两句，测试用例靠名字表达；格式和取舍写进 `AGENTS.md`、`README.md` 各一处。
- 不跑不带参数的 `go fmt`（它会重排整个包）；只对新建的文件跑 `gofmt -w <文件>`。
- 每个任务单独提交到 `main`，不 push；`git add` 只加本任务列出的文件。提交信息用英文，`feat(s3client): …`、`feat(backup): …`、`test: …`、`docs: …`。
- Go 命令在 `chunked_check_tool/` 下执行，`git` 命令在仓库根执行。Go 二进制是 `/Users/gengyuanzhe/sdk/go1.27.1/bin/go`。
- 每个任务做完跑 `go test . -count=1`；最后一个任务做完跑 `go test -race ./...`。

## Review Focus

- `Expires` 不是 HTTP 日期（例如 `0`，或写 `UTC` 而不是 `GMT`）：上传请求里原样带着（Task 2 `TestS3ClientPutObjectStreamSendsTheContentHeadersAndTags`）。
- 自定义元数据的值是空的或含非 ASCII 字节：上传请求里原样带着（Task 2 同上）。
- 标签的名字或值是空的：编码成 `=值` 或 `名字=`，不丢（Task 2 `TestEncodeTagging`）。
- 访问权限的应答带 XML 声明、换行和注释：PutObjectAcl 的正文和它逐字节相同（Task 3 `TestS3ClientGetObjectACLReturnsTheAnswerBytes`、`TestS3ClientPutObjectACLSendsTheGivenBytes`）。
- HEAD 返回 `x-amz-tagging-count: 0`：照样读一次标签，读到空集合就不带 `x-amz-tagging`（Task 4 `TestBackupCheckerReadsTagsWhenTheCountIsZero`）。

---

### Task 1: HEAD 返回内容信息和标签个数

**Files:**
- Create: `object_meta.go`
- Modify: `s3client.go:105-117`（`S3API`）、`s3client.go:586-609`（`HeadObject`、`headObjectOnce`）、`checker.go:265`（HeadFirst 分支）
- Modify: `fakes3_test.go:96-100,149-158`（`HeadInfo`、`FakeS3.HeadObject`）、`lister_test.go:178`（`scriptedS3.HeadObject`）、`slowmode_test.go:308`（`headRecorder.HeadObject`）
- Test: `s3client_test.go:263-310`（三个 `TestS3ClientHeadObject*`）、`s3client_test.go:725-745`（`TestHeadObjectShortBucketName`）、`main_test.go:811,843`、`mpoffset_test.go:124`、`timeouts_test.go:89`

**Interfaces:**
- Consumes: 无。
- Produces:

```go
// object_meta.go
type ObjectHead struct {
	ETag                    string
	Size                    int64
	ContentType             string
	CacheControl            string
	ContentDisposition      string
	ContentEncoding         string
	ContentLanguage         string
	Expires                 string
	WebsiteRedirectLocation string
	Metadata                map[string]string
	TagCount                *int32 // nil when the answer has no x-amz-tagging-count
}
type Tag struct{ Key, Value string }

// s3client.go
HeadObject(ctx context.Context, key string) (ObjectHead, error) // S3API

// fakes3_test.go
type HeadInfo struct {
	ETag string
	Size int64
	Meta ObjectHead // the rest of the HEAD answer; ETag and Size come from the fields above
}
```

- [ ] **Step 1: 写失败的测试 `TestS3ClientHeadObjectReturnsTheContentHeaders`**（`s3client_test.go`）

桩服务器（`newOpsTestClient`）对 HEAD 回答：`ETag: "0123456789abcdef0123456789abcdef"`、`Content-Length: 11`、`Content-Type: image/jpeg`、`Cache-Control: max-age=3600`、`Content-Disposition: attachment; filename="a.jpg"`、`Content-Encoding: x-test`、`Content-Language: zh-CN`、`Expires: Wed, 21 Oct 2026 07:28:00 GMT`、`x-amz-website-redirect-location: /index.html`、`x-amz-meta-batch: 20261220`、`x-amz-tagging-count: 2`。断言 `head` 的每个字段等于这些值（ETag 去掉引号；`Metadata` 是 `map[string]string{"batch": "20261220"}`；`*head.TagCount == 2`）。第二个子测试的 HEAD 不带 `x-amz-tagging-count`，断言 `head.TagCount == nil`。

- [ ] **Step 2: 跑测试确认失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test . -run TestS3ClientHeadObject -count=1`
Expected: FAIL（编译错误：`HeadObject` 返回三个值 / `ObjectHead` 未定义）。

- [ ] **Step 3: 实现**

`object_meta.go` 放 `ObjectHead` 和 `Tag`。`S3API.HeadObject` 改返回 `(ObjectHead, error)`；`S3Client.HeadObject` 从 `s3.HeadObjectOutput` 填字段：`Expires` 取 `ExpiresString`（原始字符串），`Metadata` 取 `out.Metadata`，`TagCount` 取 `out.TagCount`。`checker.go` 改成 `head, err := c.worker.HeadObject(...)`，用 `head.ETag`、`head.Size`。`FakeS3.HeadObject` 按上面的 `HeadInfo` 返回（未设置的 key 仍是 `ETag: "0123456789abcdef0123456789abcdef"`、`Size: 1`）；`scriptedS3` 返回 `ObjectHead{}, nil`；`headRecorder` 透传。改掉上面列出的测试调用点。

- [ ] **Step 4: 跑测试确认通过**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test . -count=1`
Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add chunked_check_tool/object_meta.go chunked_check_tool/s3client.go chunked_check_tool/checker.go chunked_check_tool/fakes3_test.go chunked_check_tool/lister_test.go chunked_check_tool/slowmode_test.go chunked_check_tool/s3client_test.go chunked_check_tool/main_test.go chunked_check_tool/mpoffset_test.go chunked_check_tool/timeouts_test.go
git commit -m "feat(s3client): HEAD answers with the content headers and the tag count"
```

---

### Task 2: 上传请求带内容信息和标签

**Files:**
- Modify: `object_meta.go`（`UploadMeta`、`encodeTagging`、`uploadMeta`）、`s3client.go:105-117`（`S3API`）、`s3client.go:738-776`（`PutObjectStream`、`CreateMultipart`）、`backup.go:102-158`（两个 relay，传空的 `UploadMeta`）
- Modify: `fakes3_test.go:111-117,192-218`（`PutCall`、`FakeS3.PutObjectStream`、`CreateMultipart`）、`lister_test.go:187-197`、`s3client_v1_test.go:441-442`、`s3client_test.go:204,514,540,579,757`
- Test: `object_meta_test.go`（新建）、`s3client_test.go`

**Interfaces:**
- Consumes: `ObjectHead`、`Tag`（Task 1）。
- Produces:

```go
// object_meta.go
type UploadMeta struct {
	ContentType             string
	CacheControl            string
	ContentDisposition      string
	ContentEncoding         string
	ContentLanguage         string
	Expires                 string // sent as it is
	WebsiteRedirectLocation string
	Metadata                map[string]string
	Tagging                 string // the value of x-amz-tagging, "" for none
}
func encodeTagging(tags []Tag) string          // name and value each url.QueryEscape, "k=v" joined with "&", order kept
func uploadMeta(head ObjectHead, tags []Tag) UploadMeta

// s3client.go
PutObjectStream(ctx context.Context, bucket, key string, r io.Reader, size int64, meta UploadMeta) (string, error)
CreateMultipart(ctx context.Context, bucket, key string, meta UploadMeta) (string, error)

// fakes3_test.go
type PutCall struct { Bucket, Key, Content string; Meta UploadMeta }
type FakeCreateCall struct { Bucket, Key string; Meta UploadMeta }
FakeS3.Creates []FakeCreateCall
```

- [ ] **Step 1: 写失败的测试**

`object_meta_test.go` 的 `TestEncodeTagging`（表驱动）：`nil` → `""`；`{env, prod}` → `env=prod`；`{env, prod}, {owner, team-a}` → `env=prod&owner=team-a`（顺序照输入）；`{name, "team a"}` → `name=team+a`；`{plus, "a+b"}` → `plus=a%2Bb`；`{eq, "x=y"}` → `eq=x%3Dy`；`{path, "a/b"}` → `path=a%2Fb`；`{note, 备份}` → `note=%E5%A4%87%E4%BB%BD`；`{"", v}` → `=v`；`{k, ""}` → `k=`。

`s3client_test.go` 的 `TestS3ClientPutObjectStreamSendsTheContentHeadersAndTags` 和 `TestS3ClientCreateMultipartSendsTheContentHeadersAndTags`：桩服务器记下请求头；`UploadMeta` 用 `ContentType: image/jpeg`、`CacheControl: max-age=3600`、`ContentDisposition: attachment; filename="a.jpg"`、`ContentEncoding: x-test`、`ContentLanguage: zh-CN`、`Expires: 0`（不是日期）、`WebsiteRedirectLocation: /index.html`、`Metadata: {"batch": "20261220", "note": "备份 2026", "empty": ""}`、`Tagging: "env=prod&owner=team-a"`。断言请求头 `Content-Type`、`Cache-Control`、`Content-Disposition`、`Content-Encoding`、`Content-Language`、`Expires`（等于 `0`）、`x-amz-website-redirect-location`、`x-amz-meta-batch`、`x-amz-meta-note`、`x-amz-meta-empty`（值为空串）、`x-amz-tagging` 各自等于这些值；请求里没有 `x-amz-acl`、`x-amz-grant-read`、`x-amz-grant-full-control`、`x-amz-checksum-crc32`、`x-amz-trailer`、`Content-Encoding: aws-chunked`；`x-amz-content-sha256` 是 `UNSIGNED-PAYLOAD`；正文是原始字节。

`TestS3ClientUploadWithoutMetadataSendsWhatItSentBefore`：`UploadMeta{}` 时请求头只有 `content-length`、`content-type: application/octet-stream`、`x-amz-content-sha256: UNSIGNED-PAYLOAD`、`x-amz-date`（外加 SDK 自己的），没有 `Expires`、没有 `x-amz-meta-*`、没有 `x-amz-tagging`。

- [ ] **Step 2: 跑测试确认失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test . -run 'TestEncodeTagging|TestS3ClientPutObjectStream|TestS3ClientCreateMultipart|TestS3ClientUploadWithout' -count=1`
Expected: FAIL（编译错误 / 断言失败）。

- [ ] **Step 3: 实现**

`object_meta.go` 加 `UploadMeta`、`encodeTagging`、`uploadMeta`。`PutObjectStream`、`CreateMultipart` 把 `meta` 的字段写进 SDK 的输入（`Tagging`、`Metadata` 为空时不设）；`meta.Expires` 非空时加一个 per-call option：在 Serialize 步骤用 `middleware.After` 加中间件，把请求头 `Expires` 设成原始字符串（SDK 的 `Expires` 字段只接受时间，不走它）。`backup.go` 的两个 relay 传 `UploadMeta{}`。替身和测试调用点跟着改（`FakeS3.PutObjectStream` 记 `PutCall.Meta`，`CreateMultipart` 记 `f.Creates`）。

- [ ] **Step 4: 跑测试确认通过**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test . -count=1`
Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add chunked_check_tool/object_meta.go chunked_check_tool/object_meta_test.go chunked_check_tool/s3client.go chunked_check_tool/backup.go chunked_check_tool/fakes3_test.go chunked_check_tool/lister_test.go chunked_check_tool/s3client_v1_test.go chunked_check_tool/s3client_test.go
git commit -m "feat(s3client): uploads carry the content headers and the tags"
```

---

### Task 3: 读标签、读和写访问权限（原始字节）

**Files:**
- Modify: `s3client.go:105-117`（`S3API`）、`s3client.go:201-210`（`awsS3API`）、`s3client.go:219-278`（`tracedAPI`）、`s3client.go` 末尾（三个 `S3Client` 方法和两个中间件）
- Modify: `fakes3_test.go:48-94`（`FakeS3` 的新字段和方法）、`lister_test.go`（`scriptedS3` 的三个方法）、`s3client_v1_test.go:42-62,403-431`（`fakeCore`、`blockingCore` 的三个方法）
- Test: `s3client_test.go`、`s3client_v1_test.go:434-469`

**Interfaces:**
- Consumes: `Tag`（Task 1）。
- Produces:

```go
// s3client.go
GetObjectTagging(ctx context.Context, key string) ([]Tag, error)                 // S3API
GetObjectACL(ctx context.Context, key string) ([]byte, error)                     // the answer's body, byte for byte
PutObjectACL(ctx context.Context, bucket, key string, acl []byte) error

// fakes3_test.go
FakeS3.Tags      map[string][]Tag
FakeS3.TagErr    error
FakeS3.ACLs      map[string][]byte // unset keys answer defaultACL
FakeS3.ACLErr    error
FakeS3.ACLPuts   []FakeACLPut      // {Bucket, Key string; XML []byte}
FakeS3.PutACLErr error
```

- [ ] **Step 1: 写失败的测试**

`TestS3ClientGetObjectTaggingReturnsTheTagsInOrder`：桩服务器对 `GET /srcbucket/k1?tagging` 回答 `<Tagging><TagSet><Tag><Key>env</Key><Value>prod</Value></Tag><Tag><Key>owner</Key><Value>team a</Value></Tag></TagSet></Tagging>`；断言结果是 `[]Tag{{"env", "prod"}, {"owner", "team a"}}`。

`TestS3ClientGetObjectACLReturnsTheAnswerBytes`：桩服务器对 `GET /srcbucket/k1?acl` 回答一段带 XML 声明、换行缩进、一条注释、命名空间是 `http://obs.myclouds.com/doc/2015-06-30/` 的名单；断言返回的字节和这段应答逐字节相同。

`TestS3ClientPutObjectACLSendsTheGivenBytes`：桩服务器记下 `PUT /dstbucket/k1?acl`；断言路径、`Content-Type: application/xml`、正文和传入的字节逐字节相同（传入的字节带换行和注释）。

`TestS3ClientReportsEveryKindOfRequestOpenToTheWorkersSlot` 加三个子测试：`object tagging`（`c.GetObjectTagging(ctx, "k")`）、`object acl`（`c.GetObjectACL(ctx, "k")`）、`put object acl`（`c.PutObjectACL(ctx, "b", "k", []byte("<AccessControlPolicy/>"))`）。

- [ ] **Step 2: 跑测试确认失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test . -run 'TestS3ClientGetObjectTagging|TestS3ClientGetObjectACL|TestS3ClientPutObjectACL|TestS3ClientReportsEveryKind' -count=1`
Expected: FAIL（方法未定义）。

- [ ] **Step 3: 实现**

`awsS3API` 和 `tracedAPI` 各加 `GetObjectTagging`、`GetObjectAcl`、`PutObjectAcl`（`tracedAPI` 的三个方法和其他方法写法相同：发请求前 `t.req.Store(monoNow())`，返回后 `t.req.Store(0)`）。

- `S3Client.GetObjectTagging`：`out.TagSet` 按应答顺序转成 `[]Tag`。
- `S3Client.GetObjectACL`：per-call option 在 Deserialize 步骤用 `middleware.After` 加中间件；先调 `next.HandleDeserialize`，从 `out.RawResponse.(*smithyhttp.Response)` 把正文读进内存，换一个新的 reader 回去，字节留在闭包里；方法返回这份字节。
- `S3Client.PutObjectACL`：输入给 `AccessControlPolicy: &types.AccessControlPolicy{}`（占位，让 SDK 走有正文的路），per-call option 在 Serialize 步骤用 `middleware.After` 加中间件，用 `SetStream` 把请求正文换成传入的字节（包一层带 `Close` 的 `*bytes.Reader`），`Content-Type` 设成 `application/xml`。

读中间件必须用 `middleware.After`（在 SDK 自己的解析器之后、传输之前）；用 `Before` 会在请求发出之前运行，抓到 0 字节。

`FakeS3` 的三个方法按上面的字段实现（`ACLs` 没有的 key 返回一段默认名单：Owner 和一条 FULL_CONTROL 授权）；`scriptedS3` 的三个方法返回零值；`fakeCore`、`blockingCore` 各加三个方法。

- [ ] **Step 4: 跑测试确认通过**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test . -count=1`
Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add chunked_check_tool/s3client.go chunked_check_tool/fakes3_test.go chunked_check_tool/lister_test.go chunked_check_tool/s3client_v1_test.go chunked_check_tool/s3client_test.go
git commit -m "feat(s3client): read the tags, read and write the access permissions as raw XML"
```

---

### Task 4: 备份一个对象的流程

**Files:**
- Modify: `backup.go:56-158`（`Handle`、`backup`、两个 relay）
- Modify: `fakes3_test.go`（`FakeS3.Seq []string`：`HeadObject`、`GetObjectTagging`、`GetObjectACL`、`PutObjectStream`、`CreateMultipart`、`UploadPart`、`CompleteMultipart`、`PutObjectACL` 各自把自己的名字追加进去）
- Test: `backup_test.go`、`slowmode_test.go:820-906`

**Interfaces:**
- Consumes: `ObjectHead`、`Tag`、`UploadMeta`、`uploadMeta`（Task 1、2），`S3API` 的三个新方法（Task 3）。
- Produces: `BackupChecker.Handle` 的请求顺序和 `backup_failed.log` 里的三个新 `stage`：`tags`、`acl`、`acl_write`。

- [ ] **Step 1: 写失败的测试**（`backup_test.go`）

每个测试用 `newBackupTestEnv` 和一个 `FakeS3`；`Heads` 里给 `k1` 的 `Meta` 填内容信息、`Metadata: {"batch": "20261220"}`、`TagCount: aws.Int32(2)`，`Tags: {"k1": {{"env", "prod"}, {"owner", "team-a"}}}`，`ACLs: {"k1": srcACL}`（`srcACL` 是一段带换行的名单）。

- `TestBackupCheckerCarriesTheMetadataOntoTheBackupObject`：`Handle` 之后 `f.Seq` 是 `["head", "tagging", "acl", "put", "putacl"]`；`f.Puts[0].Meta` 等于 `uploadMeta(head, tags)`；`f.ACLPuts` 恰好一条，桶是 `dstbucket`、key 是 `k1`、正文等于 `srcACL`；`backup_ok.txt` 是原始行。
- `TestBackupCheckerMultipartCarriesTheMetadataAndWritesTheACLAfterComplete`（两段，offsets `[0,5]`）：`f.Seq` 是 `["head", "tagging", "acl", "create", "part", "part", "complete", "putacl"]`；`f.Creates[0].Meta` 等于 `uploadMeta(head, tags)`；`f.ACLPuts` 一条。
- `TestBackupCheckerDoesNotReadTagsWithoutATagCount`：`Meta.TagCount` 为 nil → `f.Seq` 是 `["head", "acl", "put", "putacl"]`。
- `TestBackupCheckerReadsTagsWhenTheCountIsZero`：`TagCount` 是 0 → `f.Seq` 里有 `"tagging"`；`f.Puts[0].Meta.Tagging` 是 `""`。
- `TestBackupCheckerTaggingFailureFailsBeforeAnyUpload`：`TagErr` 是 403 → `backup_failed.txt` 是原始行、`backup_failed.log` 含 `stage=tags`、`f.Seq` 是 `["head", "tagging"]`。
- `TestBackupCheckerACLFailureFailsBeforeAnyUpload`：`ACLErr` 是 403 → `stage=acl`，`f.Seq` 是 `["head", "acl"]`。
- `TestBackupCheckerEmptyACLBodyFailsBeforeAnyUpload`：`ACLs["k1"]` 是空切片 → `stage=acl`，`f.Seq` 是 `["head", "acl"]`，`Handle` 返回 `nodeAnswered` 和 nil 错误。
- `TestBackupCheckerPutACLFailureFailsTheRow`：`PutACLErr` 是 500 → `stage=acl_write`，`f.Seq` 以 `"putacl"` 结尾，`len(f.Puts) == 1`。
- `TestBackupCheckerETagMismatchWritesNoACL`：源 ETag 和行里的不一样 → `f.Seq` 里没有 `"putacl"`，`backup_failed.log` 含 `stage=etag`。

`slowmode_test.go` 的 `TestBackupCheckerHandleReturnsOnlyTheErrorThatPutsTheWorkerInSlowMode` 给三种新请求各加三个用例（`file` 都是 `backup_failed.txt`）：没有应答（`errors.New("dial tcp: connection refused")`）和 503 → `nodeFailed`；403（`PutObjectACL` 用 400）→ `nodeAnswered`。

- [ ] **Step 2: 跑测试确认失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test . -run 'TestBackupChecker|TestRunBackupWorker' -count=1`
Expected: FAIL（`f.Seq` 不含新请求 / `stage=tags` 等缺失）。

- [ ] **Step 3: 实现**（`backup.go`）

`Handle`：HEAD 失败记 `stage=head`；ETag 和行里不一样记 mismatch（不变）；否则进 `backup(task, head)`。

`backup(task, head)` 按顺序：

1. `head.TagCount != nil` 时 `GetObjectTagging`，出错记 `stage=tags`。
2. `GetObjectACL`，出错记 `stage=acl`；正文为空时也记 `stage=acl`，但返回 `nodeAnswered`、nil 错误（不是节点故障）。
3. 上传（普通对象或多段），带 `uploadMeta(head, tags)`；出错记 `stage=upload`（多段照旧 abort）。
4. ETag 不一样记 `stage=etag`，返回 `nodeAnswered`、nil 错误。
5. `PutObjectACL(备份桶, key, acl)`，出错记 `stage=acl_write`。
6. 记 `backup_ok.txt`。

- [ ] **Step 4: 跑测试确认通过**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test . -count=1`
Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add chunked_check_tool/backup.go chunked_check_tool/fakes3_test.go chunked_check_tool/backup_test.go chunked_check_tool/slowmode_test.go
git commit -m "feat(backup): carry the source object's metadata, tags and access permissions onto the backup object"
```

---

### Task 5: 走完整流程的测试和四个 HTTP 层的假 S3

**Files:**
- Modify: `main_backup_test.go:34-78`（`fakeBackupS3Server` 的字段）、`main_backup_test.go:100-264`（`handle`）
- Modify: `backup_resume_kill_test.go:50-167`（`backupKillS3`）、`batch_backup_kill_test.go:53-160`（`batchBackupKillS3`）、`batch_backup_test.go:235-400`（`batchBackupS3`）
- Test: `main_backup_test.go`、`backup_resume_kill_test.go`

**Interfaces:**
- Consumes: Task 4 的流程。
- Produces: 四个假 S3 都多三样：源对象 `GET ?acl` 回答一段名单（`aclXML`），备份桶的 `PUT ?acl` 回答 200 并记下正文（按对象名），源对象 `GET ?tagging` 回答 `<Tagging><TagSet/></Tagging>`。

- [ ] **Step 1: 写失败的测试**

`main_backup_test.go` 的 `TestRunBackupFileWritesTheSourceACLOntoTheBackupObject`：照 `TestRunBackupFileEndToEnd` 的写法起一次 `-backup-file` 运行（清单一行，对象在源桶里）。断言：运行成功；`backup_ok.txt` 有这一行；假服务器记下的 `PUT ?acl` 正文等于它给源对象的 `GET ?acl` 应答。

`backup_resume_kill_test.go` 的 `TestBackupRunKilledBeforeTheACLIsWrittenResumesAndWritesIt`：照 `TestBackupRunSurvivesKillAndResumesToEnd` 的写法（真实子进程、`SIGKILL`、`-resume-backup` 续到同一个目录），把假 S3 扣住的请求换成第 31 行的 `PUT ?acl`。断言：被杀的那一轮里备份桶已经有第 31 行的对象（字节传完了），但没有它的 `PUT ?acl`；checkpoint 是第 30 行；续跑之后第 31 行有 `PUT ?acl`，`backup_ok.txt` 里有它。

- [ ] **Step 2: 跑测试确认失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test . -run 'TestRunBackupFile|TestBackupRunKilled' -count=1`
Expected: FAIL（假服务器对 `?acl` 回答 400 或把名单当成对象内容，这一行进了 `backup_failed.txt`）。

- [ ] **Step 3: 实现**

四个假 S3 的 `handle` 各加三个分支，放在「源对象的 `GET`」和「写备份桶的 `PUT`」这两个通用分支之前：

- 源桶的 `GET` 带 `acl` 查询参数：回答名单，`Content-Type: application/xml`。
- 源桶的 `GET` 带 `tagging` 查询参数：回答 `<Tagging><TagSet/></Tagging>`。
- 备份桶的 `PUT` 带 `acl` 查询参数：读下请求正文、按对象名记进 `aclPuts`，回答 200。

带 `acl`、`tagging` 查询参数的请求不计入对象下载次数（`objectRequests`、`gets`、`downloads`），也不参与「扣住某个 GET」的条件；`batchBackupS3.requests` 照计。`backupKillS3` 另加一个「扣住第 N 行的 `PUT ?acl`」的开关和 `holding` 标志，给第二个测试用。

- [ ] **Step 4: 跑测试确认通过**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test . -count=1`
Expected: PASS（`TestRunBackupFileEndToEnd`、`TestBackupRunSurvivesKillAndResumesToEnd`、`TestBatchBackupRunSurvivesKillAndResumesToEnd` 和备份运行的测试都照常通过）。

- [ ] **Step 5: 提交**

```bash
git add chunked_check_tool/main_backup_test.go chunked_check_tool/backup_resume_kill_test.go chunked_check_tool/batch_backup_kill_test.go chunked_check_tool/batch_backup_test.go
git commit -m "test: the backup run writes the source object's access permissions onto the backup object"
```

---

### Task 6: 文档

**Files:**
- Modify: `README.md`（`## backup-file 模式`，第 223 行起）
- Modify: `AGENTS.md`（不变量 18；新增不变量 33）
- Modify: `docs/ai-test-guide.md`（A2 备份）

**Interfaces:**
- Consumes: Task 1–5 的最终行为。
- Produces: 无。

- [ ] **Step 1: 改 `README.md`**

在 `## backup-file 模式` 里写：备份对象带着源对象的八项内容信息、标签和访问权限；访问权限在上传之后用 PutObjectAcl 原样写回；读不到标签或访问权限的行进 `backup_failed.txt`（`backup_failed.log` 的 `stage` 是 `tags`、`acl`；写访问权限失败是 `acl_write`）；没有标签的对象不读标签；不做读回核对。再写一句：别的账户当主人的对象会在某一步进 `backup_failed.txt`（内部存储拒绝把别的账户的编号写进访问权限）。

- [ ] **Step 2: 改 `AGENTS.md`**

不变量 18 加上元数据这一段；新增不变量 33「备份带上对象的元数据」：流程、`ObjectHead`、标签的读取条件、访问权限原样写回的两个中间件（位置和 `middleware.After`）、三个 `stage`、上传不带访问权限、不做读回核对、测试名。

- [ ] **Step 3: 改 `docs/ai-test-guide.md`**

A2 的期望里加一条：备份桶里的对象带着源对象的元数据（`mc stat` 看内容类型等；标签和访问权限用 `mc tag list`、`mc acl get` 看）。

- [ ] **Step 4: 跑全量测试**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race ./...`
Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add chunked_check_tool/README.md chunked_check_tool/AGENTS.md chunked_check_tool/docs/ai-test-guide.md
git commit -m "docs: the backup carries the object's metadata, tags and access permissions"
```
