# AGENTS.md — aws_chunked_uploader

本文件面向在本仓库工作的 AI 代理（和人类工程师）。改动前先读完对应章节。

## 1. 项目意图

往一个 S3 存储上传普通的对象，每个对象一次传完，用来给私有存储造测试数据：私有存储把 aws-chunked 上传的分帧格式、尾部校验和、分块签名当作对象内容原样存下（根 `AGENTS.md` 第 5 节），而 `chunked_check_tool` 要找出这样的对象。每个上传的签名都由真实的客户端库完成。

PUT 请求的请求体有三种编码方式，按请求头 `x-amz-content-sha256` 的值区分：

| 工具里的名字 | `x-amz-content-sha256` | 请求体的样子 |
|---|---|---|
| `unsigned-trailer` | `STREAMING-UNSIGNED-PAYLOAD-TRAILER` | 每块以 `<十六进制字节数>\r\n` 开头；最后是 `0\r\n` 和 `x-amz-checksum-sha256:<值>` |
| `signed` | `STREAMING-AWS4-HMAC-SHA256-PAYLOAD` | 每块以 `<十六进制字节数>;chunk-signature=<签名>\r\n` 开头 |
| `signed-trailer` | `STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER` | 和 `signed` 一样，最后再多一段校验和与 `x-amz-trailer-signature` |

除这三种之外，还有一种 POST 上传，名字是 `post`。它不是请求体的编码方式，而是另一种请求：发到桶的地址，请求体是一个表单（`multipart/form-data`），对象内容是表单的最后一个字段 `file`，其余字段是对象名、签名相关的字段和策略（`policy`，一份列出上传必须满足的条件的 JSON），minio-go 的表单里还有桶名 `bucket`。带 tag 时表单里还有 `tagging` 字段。两个 SDK 都只给 POST 上传签名，请求由工具发送（见第 2 节的「POST 上传」）。

一共六种组合（`ways`）：aws/`unsigned-trailer`、minio/`unsigned-trailer`、minio/`signed`、minio/`signed-trailer`、aws/`post`、minio/`post`。配置里的 `ways` 可以只选其中几种（写法是 `sdk/kind`），不写时六种都传；`count` 和 `object_size` 对选中的每种组合一样。POST 上传可以带 tag，由配置项 `tagging` 决定（见第 5 节）。

**不在本工具范围**：建桶、多段上传、并发、重试、结果文件。

## 2. 调研结论（2026-12-10）

按根 `AGENTS.md` 第 4 节的顺序查了三个来源。下面的结论先来自读源码，然后由 `TestEveryWayGoesOutInTheShapeOfItsKind` 对着记录服务器跑了一遍，再由 `TestUploadsAreAcceptedByARealStorage` 在本地 minio 上跑了一遍（minio 会校验分块签名和校验和）。

**AWS 文档**

- `https://docs.aws.amazon.com/AmazonS3/latest/developerguide/sigv4-streaming.html`：带签名的分块上传。请求头是 `x-amz-content-sha256: STREAMING-AWS4-HMAC-SHA256-PAYLOAD`、`Content-Encoding: aws-chunked`、`x-amz-decoded-content-length`；每块是 `<十六进制字节数>;chunk-signature=<签名>\r\n<数据>\r\n`，最后一块字节数为 0。
- `https://docs.aws.amazon.com/AmazonS3/latest/developerguide/sigv4-streaming-trailers.html`：带签名并带尾部校验和的上传。多一个 `x-amz-trailer` 请求头；最后一块之后是校验和那一行（行尾是一个 `\n`）和 `x-amz-trailer-signature:<签名>`。
- `https://docs.aws.amazon.com/zh_cn/AmazonS3/latest/userguide/checking-object-integrity-upload.html` 的「尾随分块格式」一节：不带签名的尾部校验和有两种写法，校验和值后面可以有一个 `\n`，也可以直接跟 `\r\n\r\n`，用哪一种因客户端而异。

**aws-sdk-go-v2 v1.48.0**（`service/s3` v1.114.10、`service/internal/checksum` v1.11.13）

- 只会发 `unsigned-trailer`，而且只对 https 端点发。`service/internal/checksum/middleware_compute_input_checksum.go` 的 `ComputeInputPayloadChecksum.HandleFinalize`：请求是 https、请求体非空、这个操作支持尾部校验和（`PutObject` 支持，见 `service/s3/api_op_PutObject.go` 的 `EnableTrailingChecksum: true`）时，走尾部校验和。
- 端点是 http 时：请求体不能回到开头就报错 `unseekable stream is not supported without TLS and trailing checksum`；能回到开头时先算好校验和，发的是不带分帧的普通 PUT。
- 请求体由 `aws_chunked_encoding.go` 的 `newUnsignedAWSChunkedEncoding` 生成。长度已知时只有一个数据块。校验和值的后面直接是 `\r\n\r\n`，没有 `\n`。
- 不指定算法时校验和默认是 CRC32（`middleware_setup_context.go` 的 `SetupInputContext`）。工具指定 SHA256，和 minio-go 那一列一致。
- 整个模块里没有给数据块签名、也没有计算 `x-amz-trailer-signature` 的代码，所以它发不出另外两种。

**minio-go v7.4.1**（v7.3.0 的这一段逻辑相同）

- 按端点是 http 还是 https 来选方式，见 `api.go` 的 `executeMethod`：
  - http：调 `signer.StreamingSignV4`，数据块带签名。
  - https：`X-Amz-Content-Sha256` 是 `UNSIGNED-PAYLOAD`；有尾部校验和时是 `STREAMING-UNSIGNED-PAYLOAD-TRAILER`，并调 `signer.SignV4Trailer`。
- 带不带尾部校验和，取决于这次请求有没有设校验和。`api-put-object-streaming.go` 的 `putObjectDo` 里，`opts.Checksum` 设了就会带上；`api.go` 的 `executeMethod` 据此设 `metadata.trailer`。
- `pkg/signer/request-signature-streaming.go` 的 `prepareStreamingRequest`：有尾部校验和时用 `STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER`，否则用 `STREAMING-AWS4-HMAC-SHA256-PAYLOAD`。每块 64 KiB（`payloadChunkSize`）。
- 不带尾部校验和的签名上传，请求体在最后一块之后还有一个 `\r\n`（`signChunk` 的 `addCrLf`）。AWS 文档的例子里没有这一段，这是 minio-go 自己的写法。
- 带尾部校验和的两种结尾里，校验和那一行以单个 `\n` 结束（`addTrailer`、`addSignedTrailer`），是 AWS 文档写的那种写法。

所以要凑齐三种方式，minio-go 得同时走 http 和 https 两条路。

### POST 上传（2026-12-11）

同样查了三个来源。结论先来自读源码，然后由 `TestEveryWayGoesOutInTheShapeOfItsKind`、`TestAPostUploadCarriesItsTagsInTheFormAndInThePolicy` 对着记录服务器跑了一遍，再由 `TestUploadsAreAcceptedByARealStorage`、`TestTagsOfAPostUploadAreStored` 在本地 minio 上跑了一遍（minio 会校验策略和它的签名）。

**AWS 文档**（这几页在 Developer Guide 下，旧的 `API/` 地址会跳到首页）

- `https://docs.aws.amazon.com/AmazonS3/latest/developerguide/RESTObjectPOST.html`（POST Object）：参数用表单字段传，不放在请求头里；`file` 必须是最后一个字段。tag 用名为 `tagging` 的字段传，值是 XML：`<Tagging><TagSet><Tag><Key>名字</Key><Value>值</Value></Tag></TagSet></Tagging>`。不写 `success_action_status` 时，上传成功后回 204 和一个空的应答，应答里没有 ETag。
- `https://docs.aws.amazon.com/AmazonS3/latest/developerguide/sigv4-HTTPPOSTConstructPolicy.html`（POST Policy）：除了 `x-amz-signature`、`file`、`policy`，每个表单字段都要在策略里有一条和它匹配的条件，所以 `tagging` 也要写进策略。
- `https://docs.aws.amazon.com/AmazonS3/latest/developerguide/sigv4-post-example.html`：表单字段的名字不分大小写。
- `https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-tagging.html`（Tagging objects）：一个对象最多 10 个 tag，tag 的名字互不相同。

**aws-sdk-go-v2 v1.48.0**（`service/s3` v1.114.10）

- `presign_post.go` 的 `PresignClient.PresignPostObject` 返回桶的地址（`URL`）和表单字段（`Values`）。它的注释写明这些值是给表单用的，不是可以直接发出的请求。整个模块里没有发送 POST 上传的代码。
- `PutObjectInput.Tagging` 在这里不起作用。`createPolicyDocument` 只往策略里写算法、桶、密钥标识、日期，以及调用方通过 `PresignPostOptions.Conditions` 传进来的条件。
- 它写的字段名首字母大写（`X-Amz-Algorithm`、`X-Amz-Signature`），到期时间写成 RFC3339（例如 `2026-12-11T08:30:00Z`）。默认 15 分钟后到期。
- 它不检查 tag：条件原样写进策略，由存储判断接不接受。

**minio-go v7.4.1**

- `post-policy.go` 的 `NewPostPolicy`、`SetBucket`、`SetKey`、`SetTagging` 组出策略，`api-presigned.go` 的 `PresignedPostPolicy` 对它签名，返回桶的地址和表单字段。发送留给调用方；它自己的功能测试 `testPresignedPostPolicy`（`functional_tests.go`）用 `mime/multipart` 拼表单，再用 `http.Client` 发出去。
- `SetTagging` 做两件事：把 `tagging` 字段放进表单，把 `["eq","$tagging","<XML>"]` 这条条件写进策略。
- `SetTagging` 会先用 `pkg/tags/tags.go` 的 `ParseObjectXML` 检查 tag：名字和值只能含字母、数字、空格和 `+ - = . _ : / @`（`validTagKeyValue`），名字最多 128 个字符、值最多 256 个（`maxKeyLength`、`maxValueLength`），最多 10 个（`maxObjectTagCount`）。不符合时返回错误，不发请求。它的错误只说 XML 不合法，所以 `minioPost` 在这条错误前面写明出错的是 `tagging` 配置的 tag，并列出这些规则。
- 它写的字段名全小写（`x-amz-algorithm`、`x-amz-signature`），表单里多一个 `bucket` 字段，到期时间带毫秒（`2006-01-02T15:04:05.000Z`）。桶的地址带结尾的 `/`（`/bucket/`），aws-sdk-go-v2 的不带。

所以两个 SDK 各有一种 POST 组合，签名之后的发送由工具完成，两种组合共用 `post.go` 的 `postForm`。

## 3. 模块布局

| 文件 | 职责 |
|---|---|
| `main.go` | 参数解析、读配置、打印配置、调用 `run`，有失败时退出码 1 |
| `config.go` | `Config` 和 `LoadConfig`（YAML，补默认值，检查能不能做）、`configLines`（打印配置，不打印密钥）、`taggingXML`（tag 转成 XML） |
| `upload.go` | `kind`（一种上传方式）、`ways`（六种组合）、`objectKey`、`run`（依次上传并汇报）、`wire`（把请求送到存储）、`awsUploader`、`minioUploader` |
| `post.go` | `kindPost`、`awsUploader.post`（aws 签名）、`minioPost`（minio 签名）、`postForm`（拼表单并发送，两种组合共用） |

## 4. 关键不变量

1. **SDK被告知的 scheme 和存储实际的 scheme 是两回事**。两个 SDK 都按端点的 scheme 选编码方式（见第 2 节），而存储可能只有 http 或只有 https。所以 `awsUploader` 把端点写成 `https://…`，`minioUploader` 按 `kind.signed` 设置 `Secure`；`wire.RoundTrip` 在发请求之前把 URL 的 scheme 换成配置里的 `scheme`，请求头和请求体原样不动。签名和 scheme 无关，所以换掉之后请求仍然有效。去掉这次替换，存储只开一种 scheme 时，四种组合里有两种发不出去。POST 上传也经过这次替换：SDK 给的地址是它被告知的 scheme，`postForm` 把请求交给 `wire.RoundTrip` 发送。
2. **每个上传都核对发出去的请求**。`wire` 记下最近一个请求的 `X-Amz-Content-Sha256`、方法和 `Content-Type`。PUT 的组合拿 `X-Amz-Content-Sha256` 和应有的值比；POST 的组合要求方法是 POST、`Content-Type` 是 `multipart/form-data`。不一样时记为失败，即使存储把请求收下了。SDK 换了版本、选方式的规则变了，靠这一条发现。
3. **aws-sdk-go-v2 在 PUT 里只用于 `unsigned-trailer`，另外给 POST 上传签名**。`awsUploader.upload` 收到别的 PUT 方式直接返回错误，不发请求。
4. **minio-go 每种方式一个客户端**，客户端按「端点 + 方式」缓存。`Secure` 和 `TrailingHeaders` 在建客户端时定下，不能换：
   - `unsigned-trailer`：`Secure: true`、`TrailingHeaders: true`、`Checksum: ChecksumSHA256`。
   - `signed`：`Secure: false`，不设校验和。
   - `signed-trailer`：`Secure: false`、`TrailingHeaders: true`、`Checksum: ChecksumSHA256`。
   - `post`：`Secure: true`、`TrailingHeaders: false`，不设校验和。这个客户端只用来签名，不发请求。
   PUT 的每次上传都带 `DisableMultipart: true`，保证是单次 PUT。
5. **上传不重试**。aws-sdk-go-v2 设了 `Retryer: aws.NopRetryer{}`，minio-go 设了 `MaxRetries: 1`。存储不应答或者拒绝请求时当场报出来。
6. **上传是依次做的**。`wire` 对最近一个请求的记录（`header`、`method`、`contentType`）只有一份，上传返回之后才读。要加并发的话，每个上传得有自己的一份记录。
7. **请求体要能回到开头**。两种 SDK 拿到的都是 `bytes.Reader`。aws-sdk-go-v2 对不能回到开头的请求体，在 http 端点下直接报错。
8. **SDK 留在对象名里**。对象名是 `{prefix}{SDK}_{类型}_{序号}`，例如 `aws-chunked/aws_unsigned-trailer_000000`，只由 `objectKey` 生成。`aws/unsigned-trailer` 和 `minio/unsigned-trailer` 是同一个类型，名字里去掉 SDK 两者就重名，后传的覆盖先传的（用户 2026-12-10 选定留着 SDK）。类型名保留连字符，序号 6 位、从 0 开始。
9. **POST 上传由 SDK 签名、工具发送**。`aws/post` 和 `minio/post` 都只让 SDK 产出桶的地址和表单字段，表单由 `postForm` 拼好并发出去：`file` 是最后一个字段，其余字段的先后不固定。协议对表单字段的顺序只有这一条要求，不要给字段排序（用户 2026-12-12 定）。请求只发一次，走 `wire` 的连接而不是 `http.Client`，所以不跟随重定向。
10. **tag 同时写在表单和策略里**。配置里的 `tagging` 转成 XML（`taggingXML`，tag 的先后不固定），放进表单的 `tagging` 字段，同时策略里要有一条「`tagging` 等于这段 XML」的条件。minio-go 的 `SetTagging` 两件事一起做；aws-sdk-go-v2 只在调用方把条件传进 `PresignPostOptions.Conditions` 时写策略，表单字段由工具加上。工具自己不检查 tag；minio-go 检查，aws-sdk-go-v2 不检查（见第 2 节）。PUT 的组合不带 tag。

## 5. 命令行与配置

```
-c <path>          # 配置文件，必填
-bkt <bucket>      # 桶名，必填；桶要事先建好
```

配置字段和默认值见 `README.md`。目录里的 `config.yaml` 是带注释的配置模板，密钥是占位符；`TestTheShippedConfigTemplateLoads` 保证工具能原样读入它，它列出了全部六种组合，并且写了一组 tag。改配置字段时一起改模板。`LoadConfig` 对做不了的情况报错：没有 `endpoints`、`scheme` 不是 `http` 或 `https`、没有 `ak` 或 `sk`、`object_size` 小于 1、`count` 小于 1、`ways` 里有六种组合之外的名字、`content_bytes` 里有一项不是恰好一个字节。空对象不报错上传的话，两种 SDK 都不会带分帧编码，所以不算 PUT 的三种里的任何一种。

`Config.Ways` 是配置里写的名字，`Config.ways` 是它们对应的组合，`LoadConfig` 在检查通过之后填。`uploadWays` 返回要上传的组合：配置里写了就是那几种，按写的顺序；没写就是全部六种。`run` 只按它返回的组合上传和汇总。

`Config.Tagging` 是配置里 `tagging` 写的 tag（名字到值），`Config.taggingXML` 是它转成的 XML，也就是表单 `tagging` 字段的值，同样在检查通过之后填。不写 `tagging` 时它是空的，POST 上传不带 tag。

`Config.ContentBytes` 是配置里 `content_bytes` 写的每一项，`Config.bodyBytes` 是它们对应的字节，同样在检查通过之后填。`content()` 按这些字节循环填满 `object_size`；一项都没有时，内容是 0–255 全部字节值循环。所有对象的内容相同。

## 6. 输出

只有标准输出，没有结果文件。每个上传一行（`ok` 或 `FAIL`），然后每种组合一行 `summary`，最后一行总数。退出码：0 没有失败，1 有上传失败，2 参数或配置有问题。每行带时间。存储的应答里有 ETag 时，`ok` 行带上 `etag=`；没有时不带。minio 对 POST 上传的应答里有 ETag；AWS 文档写的默认应答里没有。

## 7. 编译与测试

```bash
go build -o aws_chunked_uploader .
go test -race ./...
```

Go 1.27 二进制路径：`/Users/gengyuanzhe/sdk/go1.27.1/bin/go`。

- `TestEveryWayGoesOutInTheShapeOfItsKind`：六种组合 × 存储是 http 和 https，共十二格。对着测试里的记录服务器，核对请求头、`x-amz-decoded-content-length`、请求体解出来的内容、开头的块、结尾的样式。对 POST 的两种核对：请求是发到桶地址的 POST、请求体是表单、`file` 是最后一个字段并且内容是对象内容、没有 `tagging` 字段。字段按名字放进 map 里核对，不依赖它们的先后。
- `TestUploadsAreAcceptedByARealStorage`：需要一个会校验签名、策略和校验和的存储，由 `S3_ENDPOINT`、`S3_AK`、`S3_SK` 指定，不设时跳过。六种组合都上传成功，再把每个对象读回来，内容要和上传的一致。启动本地 minio 的做法见仓库其他工具的说明。
- `TestTagsOfAPostUploadAreStored`：同样需要这样一个存储。用两种 POST 组合各上传一个带 tag 的对象，再读回 tag，和配置的 tag 一致。
- `TestAPostUploadCarriesItsTagsInTheFormAndInThePolicy`：带 tag 的 POST 上传，表单里有 `tagging` 字段，策略里有一条「`tagging` 等于这段 XML」的条件（两个 SDK 写法不同，按 JSON 读回来核对）。
- `TestMinioPostRefusesATagItsSdkRejectsWithoutSending`：tag 不符合 AWS 的规则时，`minio/post` 报错、不发请求；报错里写明是 `tagging` 配置的 tag 不符合规则，列出规则，并保留 minio-go 自己的那句话。
- `TestAwsPostSendsATagMinioGoRefuses`：同一个 tag 走 `aws/post` 时照常发出，存储收到一个请求。aws-sdk-go-v2 不检查 tag。
- `TestAPostUploadDoesNotFollowARedirect`：存储回 301 或 307 时不上传到它指向的地址，只发了一个请求，结果记为失败。
- `TestRunGivesTheConfiguredTagsToTheUploads`、`TestRunLeavesTheEtagOutWhenTheStorageGivesNone`：`run` 把配置的 tag 交给每次上传；应答里没有 ETag 的上传，结果行不带 `etag=`。
- `TestLoadConfigTagging`、`TestLoadConfigWithoutTagging`、`TestTaggingXMLEscapesItsCharacters`、`TestConfigLinesNameTheTags`：`tagging` 的读入（tag 读回来按集合比较，不依赖先后；XML 转义；空的情况）和配置回显。
- `TestConfigLinesQuoteATagThatWouldNotReadBackAsOne`：tag 的值里含逗号，或含某些软件显示成换行的字符时，配置回显给它加引号。
- `TestPostWaysAreNamedAfterTheirSdk`：两种 POST 组合的对象名逐字比对。
- `TestAFailedUploadIsNotRetried`：存储回 503 时，每种 SDK 的 PUT（`unsigned-trailer`）和 POST 都只发一次请求，并且到达存储的那个请求就是上传本身（PUT 或 POST），POST 之前没有别的请求。
- `TestAFailedPostUploadsErrorIsOneLine`：POST 上传失败时，错误里带上存储的应答，并且只占一行（应答里的换行压成空格）；应答没有正文时错误只有状态。
- `TestRunUploadsOnlyTheNamedWaysInTheOrderNamed`：配置了 `ways` 时只上传写到的组合，顺序和配置一致。`TestLoadConfigWays`、`TestLoadConfigRejectsAWayItCannotUpload` 管配置的读取和检查。
- `TestLoadConfigContentBytes`、`TestLoadConfigWithoutContentBytes`、`TestLoadConfigRejectsAContentByteThatIsNotOneByte`、`TestLoadConfigNamesTheBytesOfAnEntryWithSeveralBytes`：`content_bytes` 的读入和检查，每项恰好一个字节。一项有多个字节时，报错里列出这些字节该怎么写。
- `TestContentRepeatsTheBytes`、`TestRunUploadsTheConfiguredBytes`：内容按配置的字节循环填满 `object_size`，没配置时是全部字节值。
- `TestConfigLinesNameTheContentBytes`、`TestConfigLinesQuoteAnEntryThatWouldBreakTheLine`：配置回显写出 `content_bytes`。含换行、空格这类字符的项加引号显示，回显的每一行都不被截断。
- `TestObjectKeyNamesTheSdkTheWayAndTheObject`、`TestObjectNamesOfTheWaysAreAllDifferent`：对象名逐字比对；同一个序号上六种组合的名字互不相同。

## 8. 没有验证的

- 没有在私有存储上跑过。私有存储对带尾部校验和的单次 PUT 报什么、存下什么，要实跑确认。
- POST 上传（带 tag 和不带 tag）只在本地 minio 上跑过。私有存储怎么处理 POST 上传、带 tag 时有没有差别，都没有测过。
- 带签名的两种方式在存储是 https 时的请求，只对着不校验签名的记录服务器跑过。会校验签名的本地 minio 只开了 http，在上面跑过的是存储为 http 时的六种组合，其中 `unsigned-trailer` 的两种是 SDK 被告知为 https、请求换成 http 发出的。
- aws-sdk-go-v2 报错时写「https response error」，因为工具告诉它端点是 https，即使存储是用 http 访问的。这是 SDK 的措辞，不是连错了。
- minio-go 只接受 3 到 63 个字符的桶名，更短的桶名下 minio-go 的四种组合会失败。

## 9. 工作流约定

- 实现性改动遵循 TDD：先写失败测试，再实现，再跑测试，再 commit。
- 请求里不加协议没有要求的东西（用户 2026-12-12 定）。例如 AWS 文档对 POST 表单的顺序只要求 `file` 在最后，就不要给其余字段排序。协议没有固定顺序的地方，测试用不依赖顺序的写法核对，例如把字段或 tag 读进 map 再比较。
- `aws_chunked_uploader` 二进制已被上一级目录的 `.gitignore` 忽略，不要提交。
