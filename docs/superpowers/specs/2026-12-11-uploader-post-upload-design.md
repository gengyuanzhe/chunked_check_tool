# aws_chunked_uploader：POST 上传和 tag — 设计

日期：2026-12-11

## 意图

用户要给 `aws_chunked_uploader` 增加一种新的上传方式：POST 上传，并且 POST 上传要能设置 tag。工具的用途不变：给私有存储造测试数据，让 `chunked_check_tool` 拿这些对象检查能不能查出损坏。

POST 上传和现有的三种方式不是一回事。现有的三种是 PUT 请求里请求体的三种编码，靠 `x-amz-content-sha256` 请求头的值区分。POST 上传是另一种请求：发到桶的地址，整个请求体是一个表单（`multipart/form-data`），PUT 放在请求头里的参数在这里都是表单字段，对象内容是最后一个字段 `file`。POST 上传没有 `x-amz-content-sha256` 请求头。

## 目标

- `ways` 多两种组合：`aws/post` 和 `minio/post`，一共六种。对象名是 `aws-chunked/aws_post_000000` 和 `aws-chunked/minio_post_000000`。
- 配置新增 `tagging`，写 tag 的名字和值。写了之后，所有 POST 上传都带这组 tag；不写就不带。

## 非目标

- PUT 的四种组合不带 tag。
- 工具不检查 tag 有没有存到对象上，也就是上传之后不去读对象的 tag。
- 不在表单里加 `success_action_status`，不让存储在应答里返回 ETag。
- 工具自己不检查 tag 的数量、长度和字符。minio-go 会检查（见「约束」），`minio/post` 因此受它的检查约束。
- 不改 `count`、`object_size`、`content_bytes` 的含义，它们对 POST 上传一样适用。

## 约束（调研结论，2026-12-11）

**AWS 文档**

- POST Object（`developerguide/RESTObjectPOST.html`）：参数用表单字段传；`file` 必须是最后一个字段；tag 用名为 `tagging` 的字段传，值是 XML：`<Tagging><TagSet><Tag><Key>名字</Key><Value>值</Value></Tag></TagSet></Tagging>`。
- POST Policy（`developerguide/sigv4-HTTPPOSTConstructPolicy.html`）：除了 `x-amz-signature`、`file`、`policy`，每个表单字段都要在策略里有一条和它匹配的条件，所以 `tagging` 也要写进策略。策略是一份 JSON，经过 base64 编码后放在 `policy` 字段里，再用私有密钥对它签名。
- `developerguide/sigv4-post-example.html`：表单字段的名字不分大小写。
- POST Object 页的 `success_action_status` 一项：不写这个字段时，上传成功后回 204 和一个空的应答，应答里没有 ETag。（2026-12-11 实测：minio 对 POST 上传的应答里有 `ETag` 头，所以在 minio 上结果行带 `etag=`。工具对两种情况都处理。）

**aws-sdk-go-v2 v1.114.10**（`service/s3/presign_post.go`）

- `PresignClient.PresignPostObject` 返回桶的地址（`URL`）和表单字段（`Values`）。它的注释写明这些值是给表单用的，不是可以直接发出的请求。SDK 里没有发送 POST 上传的代码。
- `PutObjectInput.Tagging` 在这里不起作用。`createPolicyDocument` 只往策略里写算法、桶、密钥标识、日期，以及调用方通过 `PresignPostOptions.Conditions` 传进来的条件。

**minio-go v7.4.1**（`post-policy.go`、`api-presigned.go`）

- 用 `NewPostPolicy`、`SetBucket`、`SetKey`、`SetTagging` 组出策略，再调 `PresignedPostPolicy`，它返回桶的地址和表单字段。
- `SetTagging` 做两件事：把 `tagging` 字段放进表单，把「`tagging` 的值等于这段 XML」的条件写进策略。
- `SetTagging` 先检查 tag（`pkg/tags/tags.go`）：名字和值只能含字母、数字、空格和 `+ - = . _ : / @`，最多 10 个。不符合时返回错误，不发请求。aws-sdk-go-v2 不做这个检查。（实现时发现，2026-12-11。）
- 发送留给调用方。它自己的功能测试 `testPresignedPostPolicy`（`functional_tests.go`）用 `mime/multipart` 拼表单，再用 `http.Client` 发出去。
- 桶名要满 3 个字符，和现有的三种 minio 组合一样。

私有存储怎么处理 POST 上传、带不带 tag 时有没有差别，都没有测过。

## 方案

考虑过三种做法：

1. **SDK 签名，工具拼表单并发送**（选定）。每种组合的签名由它的 SDK 完成，拼表单和发送只有一段代码，两个 SDK 共用。这样 aws 和 minio 各有一种 POST 上传。
2. **工具自己拼策略并签名，不经过 SDK。** 这样只有一种 POST 上传，也不符合「每个上传用真实的客户端库发出」，没有选。
3. **在表单里加 `success_action_status: 201`，让存储在应答里返回 ETag。** 这样每个 POST 上传都多一个字段，和最简单的浏览器表单不一样，没有选。

选定做法的要点：

- **组合和对象名。** `aws/post` 和 `minio/post` 排在现有四种之后。对象名的规则不变：`{prefix}{SDK}_{方式}_{序号}`。
- **方式 `post`。** `kind` 多一种 `post`。它的请求是 POST，请求体是 `multipart/form-data`。
- **签名。**
  - aws：`s3.NewPresignClient(client).PresignPostObject`，只传桶名和对象名。
  - minio：`NewPostPolicy` 之后依次 `SetBucket`、`SetKey`、`SetExpires`（15 分钟后），再调 `PresignedPostPolicy`。
- **tag。**
  - 配置里 `tagging` 的每个键值对变成 XML 里的一个 `<Tag>`，先后不固定（用户 2026-12-12 定：请求里不加协议没有要求的东西，不给 tag 排序）。
  - minio：调 `SetTagging`，它同时处理表单字段和策略里的条件。
  - aws：把条件 `{"tagging": "<XML>"}` 传给 `PresignPostOptions.Conditions`，并由工具把 `tagging` 字段加进表单。
- **发送。** 工具把 SDK 给的字段写进表单，最后把对象内容写成 `file` 字段，用 `wire` 的连接发出去。字段的先后不固定：协议只要求 `file` 在最后，不给其余字段排序（用户 2026-12-12 定，取代了最初「按字段名排序」的做法）。地址里 scheme 的替换沿用现有的做法：SDK 给的是它被告知的 scheme，`wire` 在发送前换成配置里的 `scheme`。上传只发一次，不重试。
- **核对发出去的请求。** `wire` 除了记下 `x-amz-content-sha256`，再记下最近一个请求的方法和 `Content-Type`。POST 上传发完之后，方法不是 POST 或者请求体不是 `multipart/form-data`，这一条上传记为失败。
- **应答。** 状态码是 2xx 算成功；其他状态码算失败，错误里带上状态码和应答正文。应答头里有 ETag 时，结果行照常带 `etag=`；没有时结果行是 `ok <对象名>`。
- **配置回显。** `configLines` 多一行 `tagging:`，写每个 tag 的名字和值；没写时是 `tagging: none`。

## 改动范围

- `aws_chunked_uploader/upload.go`：方式 `post`、两种新组合、tag 的 XML、拼表单和发送的代码、两个 uploader 的 POST 分支、`wire` 多记的两项、`run` 里结果行的写法。
- `aws_chunked_uploader/config.go`：`tagging` 字段、它的读取和回显。
- `aws_chunked_uploader/config.yaml`：新组合和 `tagging` 的说明。
- `aws_chunked_uploader/README.md`、`AGENTS.md`：新组合、`tagging`、调研结论、测试清单。
- 测试：`upload_test.go`、`config_test.go`、`real_s3_test.go`。

## 留给实现者

- 测试怎么组织。
- 注释和文档的措辞。
