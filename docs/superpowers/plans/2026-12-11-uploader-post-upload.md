# aws_chunked_uploader POST uploads Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `aws_chunked_uploader` 多两种上传方式 `aws/post` 和 `minio/post`（POST 上传），并且 POST 上传能按配置 `tagging` 带上 tag。

**Architecture:** 两个 SDK 都只给 POST 上传签名（给出桶的地址和表单字段），不负责发送。每个 SDK 的 uploader 各有一个 POST 分支拿到地址和字段，再交给一段共用的发送代码拼表单、发出去。`kind` 多一种 `post`；`wire` 多记请求方法和 `Content-Type`，用来核对发出去的请求。

**Tech Stack:** Go 1.27（`/Users/gengyuanzhe/sdk/go1.27.1/bin/go`）、aws-sdk-go-v2 v1.114.10 的 `PresignPostObject`、minio-go v7.4.1 的 `PresignedPostPolicy`、标准库 `mime/multipart` 和 `encoding/xml`。

**Spec:** `docs/superpowers/specs/2026-12-11-uploader-post-upload-design.md`

## Global Constraints

- 六种组合的顺序是 `aws/unsigned-trailer`、`minio/unsigned-trailer`、`minio/signed`、`minio/signed-trailer`、`aws/post`、`minio/post`。前四种的顺序不变，现有测试用 `ways[0]` 到 `ways[3]` 取它们。
- 对象名的规则不变：`{prefix}{SDK}_{方式}_{序号}`，所以 POST 上传的对象叫 `aws-chunked/aws_post_000000`、`aws-chunked/minio_post_000000`。
- 表单里 `file` 是最后一个字段，内容是对象内容。其余字段按字段名的字典序排列。
- tag 在表单里是名为 `tagging` 的字段，值是 XML：`<Tagging><TagSet><Tag><Key>名字</Key><Value>值</Value></Tag></TagSet></Tagging>`，每个 tag 一个 `<Tag>`，按键的字典序排列。同时策略里要有和它匹配的条件。
- `tagging` 不写时 POST 上传不带 tag。PUT 的四种组合永远不带 tag。
- POST 上传只发一次，不重试。存储回 2xx 算成功；其他状态码算失败，错误里带状态码和应答正文。
- 结果行：应答里有 ETag 时是 `ok <对象名> etag=<ETag>`，没有时是 `ok <对象名>`。
- 不校验 tag 的数量、长度和字符。
- 实现性改动按 TDD：先写失败测试，再实现，再跑测试，再 commit。
- 直接在 `main` 上提交，提交后不 push。

## Review Focus

1. tag 的名字或值里有 XML 里有含义的字符（`&`、`<`）：要转义后写进表单字段和策略，读回来还是原来的字符 —— Task 1 的 `TestTaggingXMLEscapesItsCharacters`，Task 3 的真实存储测试用一个带 `&` 的值读回 tag。
2. tag 的值里有换行：配置回显的每一行要仍然是一行 —— Task 1 的 `TestConfigLinesQuoteATagThatWouldBreakTheLine`。
3. `tagging` 写了但是空的（`tagging:` 或 `tagging: {}`）：POST 上传不带 tag，表单里没有 `tagging` 字段 —— Task 1 的 `TestLoadConfigWithoutTagging`，Task 2 的 `TestEveryWayGoesOutInTheShapeOfItsKind`。
4. 存储拒绝 POST 上传（回 503）：只发一次，错误里写出状态码 —— Task 2 的 `TestAFailedUploadIsNotRetried`。
5. 两个 SDK 写的签名字段名大小写不同（`X-Amz-Signature` 和 `x-amz-signature`）：测试按不区分大小写找这个字段 —— Task 2 的 `TestEveryWayGoesOutInTheShapeOfItsKind`。

---

### Task 1: 配置 `tagging`

**Files:**
- Modify: `aws_chunked_uploader/config.go`
- Modify: `aws_chunked_uploader/config_test.go`
- Modify: `aws_chunked_uploader/README.md`（`config.yaml` 示例和字段说明）

**Interfaces:**
- Consumes: 无。
- Produces:
  - `Config.Tagging map[string]string`（yaml 键 `tagging`）
  - `Config.taggingXML string`：`Tagging` 转成的 XML，`LoadConfig` 在检查通过之后填；没有 tag 时是 `""`
  - `func taggingXML(tags map[string]string) string`

- [ ] **Step 1: 提交设计文档和本计划**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool
git add docs/superpowers/specs/2026-12-11-uploader-post-upload-design.md docs/superpowers/plans/2026-12-11-uploader-post-upload.md
git commit -m "docs(uploader): design and plan for POST uploads with tags"
```

- [ ] **Step 2: 写失败的测试**

`config_test.go` 里加四个测试：

```go
// tagging names the tags of a POST upload. Each pair becomes one Tag in
// the tagging field of the form, in the order of the tag names, so that
// the same config always makes the same request.
func TestLoadConfigTagging(t *testing.T) {
	cfg, err := LoadConfig(writeConfig(t, "endpoints:\n  - 127.0.0.1:9100\nak: a\nsk: b\n"+
		"tagging:\n  purpose: post test\n  owner: cct\n  version: 2\n"))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	want := "<Tagging><TagSet>" +
		"<Tag><Key>owner</Key><Value>cct</Value></Tag>" +
		"<Tag><Key>purpose</Key><Value>post test</Value></Tag>" +
		"<Tag><Key>version</Key><Value>2</Value></Tag>" +
		"</TagSet></Tagging>"
	if cfg.taggingXML != want {
		t.Errorf("the tags are %s, want %s", cfg.taggingXML, want)
	}
}

// Left out, or written with nothing in it, a POST upload carries no tag.
func TestLoadConfigWithoutTagging(t *testing.T) {
	const good = "endpoints:\n  - 127.0.0.1:9100\nak: a\nsk: b\n"
	for _, yaml := range []string{good, good + "tagging: {}\n", good + "tagging:\n"} {
		cfg, err := LoadConfig(writeConfig(t, yaml))
		if err != nil {
			t.Fatalf("LoadConfig of %q: %v", yaml, err)
		}
		if cfg.taggingXML != "" {
			t.Errorf("LoadConfig of %q gave the tags %s, want none", yaml, cfg.taggingXML)
		}
	}
}

// A tag's name or value can hold a character that means something in XML.
// It is written escaped, so that it reads back as that character.
func TestTaggingXMLEscapesItsCharacters(t *testing.T) {
	got := taggingXML(map[string]string{"a&b": "1 < 2"})
	want := "<Tagging><TagSet><Tag><Key>a&amp;b</Key><Value>1 &lt; 2</Value></Tag></TagSet></Tagging>"
	if got != want {
		t.Errorf("taggingXML = %s, want %s", got, want)
	}
}

// The config echo names the tags. A tag holding a character that would not
// show on a line of its own, such as a line break, is shown in quotes, as
// the bytes of content_bytes are.
func TestConfigLinesNameTheTags(t *testing.T) {
	cfg := &Config{Endpoints: []string{"10.0.0.1:8080"}, Tagging: map[string]string{"purpose": "post test", "owner": "cct"}}
	if got := strings.Join(configLines(cfg), "\n"); !strings.Contains(got, "tagging: owner=cct, purpose=post test") {
		t.Errorf("the config echo does not name the tags:\n%s", got)
	}
	cfg.Tagging = map[string]string{"note": "two\nlines"}
	for _, line := range configLines(cfg) {
		if strings.ContainsAny(line, "\r\n") {
			t.Errorf("a line of the config echo holds a line break: %q", line)
		}
	}
	if got := strings.Join(configLines(cfg), "\n"); !strings.Contains(got, `tagging: "note=two\nlines"`) {
		t.Errorf("the tag with a line break is not shown quoted:\n%s", got)
	}
	cfg.Tagging = nil
	if got := strings.Join(configLines(cfg), "\n"); !strings.Contains(got, "tagging: none") {
		t.Errorf("the config echo does not say there are no tags:\n%s", got)
	}
}
```

- [ ] **Step 3: 跑测试，确认失败**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/aws_chunked_uploader
/Users/gengyuanzhe/sdk/go1.27.1/bin/go test . -run 'TestLoadConfigTagging|TestLoadConfigWithoutTagging|TestTaggingXMLEscapesItsCharacters|TestConfigLinesNameTheTags' -v
```

预期：编译失败（`cfg.taggingXML` 和 `taggingXML` 未定义）。

- [ ] **Step 4: 实现**

`config.go`：

- `Config` 加 `Tagging map[string]string`（yaml 键 `tagging`）和未导出的 `taggingXML string`，注释写明含义。
- `LoadConfig` 在 `cfg.check()` 通过之后加 `cfg.taggingXML = taggingXML(cfg.Tagging)`。
- `taggingXML` 用 `encoding/xml` 生成 XML，结构是 `Tagging` 里一个 `TagSet`，里面每个 tag 一个 `Tag`（`Key`、`Value`）；键先排序。没有 tag 时返回 `""`。
- `configLines` 在最后一行之后加一行：有 tag 时是 `tagging: <名字>=<值>`，多个用 `, ` 连接，按名字排序；没有时是 `tagging: none`。显示名字和值的规则和 `content_bytes` 的每一项相同：含有 0x21 到 0x7e 之外的字节时，整项用 `strconv.Quote` 显示。为此把 `shownContentByte` 的规则提成一个函数，两处共用。

- [ ] **Step 5: 跑测试，确认通过**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/aws_chunked_uploader
/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -count=1 -race ./...
```

预期：全部通过。

- [ ] **Step 6: 改 README**

- `config.yaml` 示例里加：

  ```yaml
  tagging:              # POST 上传带的 tag，可以不写
    owner: cct
    purpose: post-test
  ```

- 字段说明里加一段：`tagging` 写 tag 的名字和值，写了之后所有 POST 上传都带这组 tag，不写就不带；PUT 的组合不带 tag。这一步先不写 `post` 组合的内容，Task 2、Task 3 会补上。

- [ ] **Step 7: 提交**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool
git add aws_chunked_uploader/config.go aws_chunked_uploader/config_test.go aws_chunked_uploader/README.md
git commit -m "feat(uploader): tagging names the tags of a POST upload"
```

### Task 2: POST 上传

**Files:**
- Create: `aws_chunked_uploader/post.go`
- Create: `aws_chunked_uploader/post_test.go`
- Modify: `aws_chunked_uploader/upload.go`（`kind`、`ways`、两个接口、`run`、`wire`、两个 uploader 的 `upload`）
- Modify: `aws_chunked_uploader/upload_test.go`（`recordedRequest`、`newTestStorage`、`TestEveryWayGoesOutInTheShapeOfItsKind`、`TestAFailedUploadIsNotRetried`、两个假 uploader、对象名测试）
- Modify: `aws_chunked_uploader/config_test.go`（`TestLoadConfigWays` 和 `TestLoadConfigRejectsAWayItCannotUpload` 里写死的组合名单）
- Modify: `aws_chunked_uploader/config.yaml`（`ways` 的注释和列表）

**Interfaces:**
- Consumes: Task 1 的 `Config.taggingXML`。
- Produces:
  - `kindPost kind`：`name` 是 `"post"`，`header` 是 `"POST"`，`post` 是 `true`
  - `kind.post bool`：这种方式的请求是一个发到桶地址的表单
  - `ways` 多两项：`{sdk: "aws", kind: kindPost}`、`{sdk: "minio", kind: kindPost}`
  - `sdkUploader.upload(ctx context.Context, endpoint, bucket, key string, body []byte, k kind, tagging string) (etag, wentOutAs string, err error)`
  - `wayUploader.upload(ctx context.Context, endpoint, bucket, key string, body []byte, w way, tagging string) (etag, wentOutAs string, err error)`
  - `tagging` 是表单 `tagging` 字段的 XML，不带 tag 时是 `""`
  - `func postForm(ctx context.Context, w *wire, bucketURL string, fields map[string]string, key string, body []byte) (etag, wentOutAs string, err error)`：`bucketURL` 是桶的地址，`fields` 是表单字段，`key` 用来取 `file` 字段的文件名（对象名最后一段）。返回应答里的 ETag（没有时是 `""`）；请求是以表单为请求体的 POST 时 `wentOutAs` 是 `"POST"`，否则是请求的方法和 `Content-Type`。
  - `wire.method string`、`wire.contentType string`：最近一个请求的方法和 `Content-Type`

- [ ] **Step 1: 写失败的测试**

`upload_test.go` 里：

- `recordedRequest` 加三项：`method`、`path`、`contentType`。`newTestStorage` 填上它们。
- 加一个读表单的辅助函数：

  ```go
  // formParts takes apart the body of a POST upload: the form's fields by
  // name, and the content of its file field. It fails the test unless the
  // form's last field is file.
  func formParts(t *testing.T, r recordedRequest) (fields map[string]string, file []byte)
  ```

  它用 `mime.ParseMediaType` 从 `contentType` 取 boundary，再用 `multipart.NewReader` 逐个读字段。

- `TestEveryWayGoesOutInTheShapeOfItsKind` 的上传调用在最后加参数 `""`（不带 tag）。拿到 `r := *rec` 之后，ETag 的断言照旧（测试用的存储每个应答都带 `ETag` 头），然后对 `w.kind.post` 的组合换成下面这些断言，做完就结束这个子测试：

  ```go
  if wentOutAs != "POST" || r.method != "POST" || r.path != "/testbucket" {
  	t.Errorf("the upload went out as %s %s to %s, want POST /testbucket", wentOutAs, r.method, r.path)
  }
  if !strings.HasPrefix(r.contentType, "multipart/form-data") {
  	t.Errorf("Content-Type = %q, want multipart/form-data", r.contentType)
  }
  if r.contentSHA256 != "" {
  	t.Errorf("a POST upload carries x-amz-content-sha256 %q", r.contentSHA256)
  }
  fields, file := formParts(t, r)
  if fields["key"] != "some/key" || fields["policy"] == "" {
  	t.Errorf("the form names the key %q and the policy %q", fields["key"], fields["policy"])
  }
  if signature := fieldNamed(fields, "x-amz-signature"); signature == "" {
  	t.Errorf("the form has no signature among its fields %v", fields)
  }
  if _, ok := fields["tagging"]; ok {
  	t.Errorf("an upload without tags carries the tagging %q", fields["tagging"])
  }
  if !bytes.Equal(file, body) {
  	t.Errorf("the file field carries %d bytes, want the object's %d", len(file), len(body))
  }
  ```

  `fieldNamed(fields, name)` 是按不区分大小写找字段的辅助函数，签名是 `func fieldNamed(fields map[string]string, name string) string`。子测试名里的 `w.kind.name` 对 post 是 `post`，其余不变。

- `TestAFailedUploadIsNotRetried` 改成对两种方式各试一次：`[]kind{kindUnsignedTrailer, kindPost}`（上传调用的 `tagging` 参数传 `""`）。每次仍然要求只发一次请求，另外要求错误里写出 `503`。这个测试的子测试名用 `<SDK>/<方式名>`。

`post_test.go` 里：

```go
// A POST upload carries the tags twice: as the tagging field of the form,
// and in the policy the storage checks the field against.
func TestAPostUploadCarriesItsTagsInTheFormAndInThePolicy(t *testing.T) {
	const tagging = "<Tagging><TagSet><Tag><Key>owner</Key><Value>cct</Value></Tag></TagSet></Tagging>"
	for _, w := range ways[len(ways)-2:] {
		t.Run(w.sdk, func(t *testing.T) {
			srv, rec := newTestStorage(t, "http")
			up, err := newUploader(w.sdk, "http", "minioadmin", "minioadmin123")
			if err != nil {
				t.Fatalf("newUploader: %v", err)
			}
			if _, _, err := up.upload(context.Background(), srv.Listener.Addr().String(),
				"testbucket", "some/key", []byte("x"), kindPost, tagging); err != nil {
				t.Fatalf("upload: %v", err)
			}
			fields, _ := formParts(t, *rec)
			if fields["tagging"] != tagging {
				t.Errorf("the tagging field is %q, want %q", fields["tagging"], tagging)
			}
			policy, err := base64.StdEncoding.DecodeString(fields["policy"])
			if err != nil {
				t.Fatalf("the policy field does not hold base64: %v", err)
			}
			if !strings.Contains(string(policy), tagging) {
				t.Errorf("the policy does not name the tags:\n%s", policy)
			}
		})
	}
}

// The two POST ways are named in the object's name like the other ways.
func TestPostWaysAreNamedAfterTheirSdk(t *testing.T) {
	if got, want := objectKey("aws-chunked/", ways[4], 1), "aws-chunked/aws_post_000001"; got != want {
		t.Errorf("objectKey = %q, want %q", got, want)
	}
	if got, want := objectKey("aws-chunked/", ways[5], 1), "aws-chunked/minio_post_000001"; got != want {
		t.Errorf("objectKey = %q, want %q", got, want)
	}
}

// A POST upload that the storage answers without an ETag is reported
// without one; the other uploads keep theirs.
func TestRunLeavesTheEtagOutWhenTheStorageGivesNone(t *testing.T) {
	cfg := &Config{Endpoints: []string{"10.0.0.1:8080"}, ObjectSize: 10, Count: 1}
	up := &fakeUploader{noETagFor: kindPost}
	var lines []string
	if failed := run(context.Background(), cfg, "bkt", up, logLines(&lines)); failed != 0 {
		t.Fatalf("run reports %d failed uploads:\n%s", failed, strings.Join(lines, "\n"))
	}
	all := strings.Join(lines, "\n")
	if !slices.Contains(lines, "ok aws-chunked/aws_post_000000") {
		t.Errorf("the POST upload is not reported as its own line without an etag:\n%s", all)
	}
	if !slices.Contains(lines, "ok aws-chunked/aws_unsigned-trailer_000000 etag=etag") {
		t.Errorf("an upload with an ETag is not reported with it:\n%s", all)
	}
}

// run hands the configured tags to every upload; the uploaders of the PUT
// kinds leave them out.
func TestRunGivesTheConfiguredTagsToTheUploads(t *testing.T) {
	cfg := &Config{Endpoints: []string{"10.0.0.1:8080"}, ObjectSize: 10, Count: 1, taggingXML: "<Tagging/>"}
	up := &fakeUploader{}
	run(context.Background(), cfg, "bkt", up, logLines(&[]string{}))
	if len(up.taggings) != len(ways) {
		t.Fatalf("%d uploads were made, want %d", len(up.taggings), len(ways))
	}
	for i, tagging := range up.taggings {
		if tagging != "<Tagging/>" {
			t.Errorf("upload %d was given the tags %q", i, tagging)
		}
	}
}
```

- [ ] **Step 2: 跑测试，确认失败**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/aws_chunked_uploader
/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -count=1 ./...
```

预期：编译失败（`kindPost` 未定义，`upload` 的参数个数不对）。

- [ ] **Step 3: 实现**

`upload.go`：

- `kind` 加 `post bool`。`header` 的注释改成：它是请求要带上的标记，`x-amz-content-sha256` 的值；对 `post` 是请求的方法。`kind` 的注释补上 `post`：对象放在一个表单里，POST 到桶的地址，没有 `x-amz-content-sha256`。
- `ways` 末尾加两项（见 Produces）。`ways` 的注释改掉「AWS SDK 只发不带签名的一种」的说法：它在 PUT 里只发那一种，另外给 POST 上传签名。
- 两个接口的 `upload` 加 `tagging string` 参数，放在最后、`err error` 之前。
- `tool.upload` 把 `tagging` 传下去。
- `run` 调 `up.upload` 时传 `cfg.taggingXML`；成功时 `etag` 为空就报 `ok %s`，否则报 `ok %s etag=%s`。
- `wire` 加 `method`、`contentType`，`RoundTrip` 里记下它们。
- `awsUploader.upload`、`minioUploader.upload` 的开头：`k.post` 为真时转到各自的 `post` 方法。

`post.go`（包 `main`）：

- `var kindPost = kind{name: "post", header: "POST", post: true}`
- `func (u *awsUploader) post(ctx context.Context, endpoint, bucket, key string, body []byte, tagging string) (etag, wentOutAs string, err error)`：用 `s3.NewPresignClient(u.client(endpoint)).PresignPostObject` 签名，只传桶名和对象名；`tagging` 不是 `""` 时把 `map[string]string{"tagging": tagging}` 放进 `PresignPostOptions.Conditions`，并把 `tagging` 加进返回的字段里；最后调 `postForm`。
- `func (u *minioUploader) post(ctx context.Context, endpoint, bucket, key string, body []byte, tagging string) (etag, wentOutAs string, err error)`：用 `u.client(endpoint, kindPost)` 建客户端；`minio.NewPostPolicy()` 之后依次 `SetBucket`、`SetKey`、`SetExpires(time.Now().UTC().Add(15*time.Minute))`，有 tag 时 `SetTagging(tagging)`；这些调用的错误原样返回；再调 `PresignedPostPolicy`，把地址和字段交给 `postForm`。
- `postForm`：用 `multipart.NewWriter` 把 `fields` 按字段名排序后写成字段，再用 `CreateFormFile("file", path.Base(key))` 写 `key` 之外的对象内容 `body` 并 `Close`；请求是 `http.NewRequestWithContext(ctx, http.MethodPost, url, &form)`，`Content-Type` 是 `writer.FormDataContentType()`；用 `w.RoundTrip` 发送，不走 `http.Client`，所以不跟随重定向。状态码不在 200 到 299 之间时，读完最多 1024 字节的应答正文，返回 `fmt.Errorf("%s: %s", resp.Status, 正文去掉首尾空白)`。成功时读完并关闭应答正文，ETag 取应答头的 `ETag`（去掉引号）。`wentOutAs` 按 Produces 的规则，从 `w.method` 和 `w.contentType` 得出。

`upload_test.go` 的两个假 uploader（`fakeUploader`、`recordingUploader`）按新签名加参数。`fakeUploader` 加两个字段：`taggings []string`（记下每次收到的 `tagging`）和 `noETagFor kind`（这种方式返回的 ETag 是 `""`）。

- [ ] **Step 4: 跑测试，确认通过**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/aws_chunked_uploader
/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -count=1 -race ./...
```

预期：`TestLoadConfigWays`、`TestLoadConfigRejectsAWayItCannotUpload`、`TestTheShippedConfigTemplateLoads` 失败（前两个写死了四种组合的名单，模板只列了四种），其余通过。

- [ ] **Step 5: 改掉写死的组合名单和模板的 `ways`**

`config_test.go`：

- `TestLoadConfigWays` 的 `all` 加 `"aws/post"`、`"minio/post"` 两项。
- `TestLoadConfigRejectsAWayItCannotUpload` 里要求的错误文本改成六个名字，用逗号加空格连接：`aws/unsigned-trailer, minio/unsigned-trailer, minio/signed, minio/signed-trailer, aws/post, minio/post`。

`config.yaml`：`ways` 的注释里「只有下面四种」改成六种，加上这两种的说明（POST 上传：对象放在表单里发到桶的地址，SDK 只签名，工具发送）；列表加上 `aws/post`、`minio/post`。

- [ ] **Step 6: 跑测试，确认通过**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/aws_chunked_uploader
/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -count=1 -race ./...
```

预期：全部通过。`TestEveryWayGoesOutInTheShapeOfItsKind` 有 12 个子测试（六种组合乘以两种 scheme）。

- [ ] **Step 7: 提交**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool
git add aws_chunked_uploader/post.go aws_chunked_uploader/post_test.go aws_chunked_uploader/upload.go aws_chunked_uploader/upload_test.go aws_chunked_uploader/config_test.go aws_chunked_uploader/config.yaml
git commit -m "feat(uploader): an object can be uploaded in a POST form, with tags"
```

### Task 3: 真实存储上的验证、配置模板和文档

**Files:**
- Modify: `aws_chunked_uploader/real_s3_test.go`
- Modify: `aws_chunked_uploader/config.yaml`
- Modify: `aws_chunked_uploader/config_test.go`（`TestTheShippedConfigTemplateLoads`）
- Modify: `aws_chunked_uploader/README.md`
- Modify: `aws_chunked_uploader/AGENTS.md`
- Modify: `aws_chunked_uploader/main.go`（包注释）

**Interfaces:**
- Consumes: Task 1 的 `taggingXML`，Task 2 的 `kindPost`、`uploadWays`、`objectKey`。
- Produces: 无新接口。

- [ ] **Step 1: 写失败的测试**

`real_s3_test.go` 的 `TestUploadsAreAcceptedByARealStorage` 现在覆盖六种组合（它按 `ways` 循环，读回每个对象）。在它后面加一个测试：

```go
// TestTagsOfAPostUploadAreStored runs against the storage named by the
// environment, as TestUploadsAreAcceptedByARealStorage does. It uploads one
// object in each POST way with tags, then reads the tags back.
func TestTagsOfAPostUploadAreStored(t *testing.T) {
	endpoint := os.Getenv("S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("S3_ENDPOINT is not set")
	}
	// AK、SK、桶名取法和 TestUploadsAreAcceptedByARealStorage 相同。
	...
	tags := map[string]string{"owner": "R&D"}
	cfg := &Config{
		Endpoints: []string{endpoint}, Scheme: scheme, AK: ak, SK: sk,
		Prefix: "aws-chunked-uploader-test-tagged/", ObjectSize: 200 * 1024, Count: 1,
		ways:      []way{{sdk: "aws", kind: kindPost}, {sdk: "minio", kind: kindPost}},
		taggingXML: taggingXML(tags),
	}
	// run 上传，失败时 t.Fatalf。
	for _, w := range cfg.uploadWays() {
		t.Run(w.sdk, func(t *testing.T) {
			out, err := reader.client(endpoint).GetObjectTagging(ctx, &s3.GetObjectTaggingInput{
				Bucket: aws.String(bucket), Key: aws.String(objectKey(cfg.Prefix, w, 0)),
			})
			if err != nil {
				t.Fatalf("read the tags back: %v", err)
			}
			got := map[string]string{}
			for _, tag := range out.TagSet {
				got[aws.ToString(tag.Key)] = aws.ToString(tag.Value)
			}
			if len(got) != 1 || got["owner"] != "R&D" {
				t.Errorf("the object's tags are %v, want %v", got, tags)
			}
		})
	}
}
```

`config_test.go` 的 `TestTheShippedConfigTemplateLoads` 加一条断言：`cfg.taggingXML` 等于 `taggingXML(map[string]string{"owner": "cct", "purpose": "post-test"})`。

- [ ] **Step 2: 跑测试，确认失败**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/aws_chunked_uploader
/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -count=1 . -run 'TestTagsOfAPostUploadAreStored|TestTheShippedConfigTemplateLoads' -v
```

预期：`TestTheShippedConfigTemplateLoads` 失败（模板里没有 `tagging`）；`TestTagsOfAPostUploadAreStored` 跳过（没设 `S3_ENDPOINT`）。

- [ ] **Step 3: 改配置模板**

`config.yaml`：`ways` 列表之后加下面这一段（`ways` 本身在 Task 2 已经改成六种）：

```yaml
# POST 上传带的 tag，写名字和值。删掉这一段，POST 上传就不带 tag。
# PUT 的组合不带 tag。
tagging:
  owner: cct
  purpose: post-test
```

- [ ] **Step 4: 启动本地 minio，在真实存储上跑两个测试**

```bash
ls /opt/homebrew/bin/minio
mkdir -p /tmp/cct-post-minio/data
bash -c 'exec env MINIO_ROOT_USER=minioadmin MINIO_ROOT_PASSWORD=minioadmin123 /opt/homebrew/bin/minio server /tmp/cct-post-minio/data --address 127.0.0.1:9110 --console-address 127.0.0.1:9111 >> /tmp/cct-post-minio/minio.log 2>&1'
```

最后一条在后台运行。等它起来之后：

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/aws_chunked_uploader
/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -timeout 120s -exec "env S3_ENDPOINT=127.0.0.1:9110 S3_AK=minioadmin S3_SK=minioadmin123" . -run 'TestUploadsAreAcceptedByARealStorage|TestTagsOfAPostUploadAreStored' -v
```

预期：两个测试都通过。六种组合的对象读回来都和上传的内容一致；两个带 tag 的 POST 对象读回的 tag 都是 `owner=R&D`。这证明两个 SDK 签出来的 POST 上传 minio 都接受，带 tag 的策略也正确。

停掉后台的 minio，确认 9110 没有监听之后删除数据目录：

```bash
lsof -nP -iTCP:9110 -sTCP:LISTEN
rm -rf /tmp/cct-post-minio
```

- [ ] **Step 5: 跑全部测试，确认通过**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/aws_chunked_uploader
/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -count=1 -race ./...
mkdir -p /tmp/cct-post-build
/Users/gengyuanzhe/sdk/go1.27.1/bin/go build -o /tmp/cct-post-build/aws_chunked_uploader .
```

预期：全部通过，编译成功。之后单独执行 `rm -rf /tmp/cct-post-build` 删除这个目录。

- [ ] **Step 6: 改文档**

`README.md`：

- 开头一段改成：上传单次的普通对象，请求体的三种编码方式，再加上 POST 上传。
- 「上传哪几种」的表加一行 `post`：没有 `x-amz-content-sha256` 请求头，请求体是表单；两个 SDK 都只签名，由工具发送。表后的一段说明 POST 上传的样子：字段 `key`、签名相关字段、`policy`、可选的 `tagging`，最后是 `file`。
- `ways` 可以写的组合列出六个；对象名的例子加 `aws-chunked/aws_post_000001`、`aws-chunked/minio_post_000001`。
- 输出示例加一行 `2026/12/11 15:30:00 ok aws-chunked/minio_post_000000`，并说明 POST 上传成功时存储回的应答里没有 ETag，所以这一行不带 `etag=`。
- 「不写 `ways` 时四种都传」改成六种；「四种组合的 ETag 相同」这类说法照实改。
- 测试一节加 `TestTagsOfAPostUploadAreStored` 和它的运行命令（环境变量相同）。
- 「限制」里说明：私有存储怎么处理 POST 上传没有测过。

`AGENTS.md`（工具的）：

- 第 1 节：意图加上 POST 上传和 tag；表格之后说明 `post` 这一种；「不在本工具范围」去掉和它冲突的说法。
- 第 2 节：加「POST 上传」的调研结论，三个来源各写说法和位置（内容取自设计文档的「约束」一节）。
- 第 3 节：加 `post.go`、`post_test.go` 两行。
- 第 4 节：不变量 2 补上 POST 上传核对的是请求方法和 `Content-Type`；不变量 3 改成「aws-sdk-go-v2 在 PUT 里只用于 `unsigned-trailer`，另外给 POST 上传签名」；加一条不变量：POST 上传由 SDK 签名、工具发送，`file` 是最后一个字段，tag 同时写在表单字段和策略里。
- 第 5 节：`ways` 的组合、`tagging` 字段和它的默认值（不写就不带）、`Config.taggingXML`。
- 第 7 节：加新测试的清单。
- 第 8 节：加「POST 上传和 tag 没有在私有存储上跑过」。

`main.go`：包注释加上 POST 上传。

- [ ] **Step 7: 再跑一遍全部测试**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool/aws_chunked_uploader
/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -count=1 -race ./...
```

预期：全部通过。

- [ ] **Step 8: 提交**

```bash
cd /Users/gengyuanzhe/code/S3/golang/chunked_check_tool
git add aws_chunked_uploader/real_s3_test.go aws_chunked_uploader/config.yaml aws_chunked_uploader/config_test.go aws_chunked_uploader/README.md aws_chunked_uploader/AGENTS.md aws_chunked_uploader/main.go
git commit -m "feat(uploader): the template, the docs and a real-storage test for POST uploads with tags"
```
