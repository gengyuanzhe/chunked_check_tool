# 损坏判定正则可配置 + trailerRe 结尾锚（2026-12-10）

## 意图

三条判定正则（`chunkSigRe` / `trailerRe` / `chunkSizeLineRe`）原先写死在 `checker.go`。客户端或落盘形态出现新变体时只能改代码重编。改为配置文件可替换，不配就保持原来的行为。

同一次改动给 `trailerRe` 加了结尾锚：marker 是上传的结尾，所以也是对象的结尾；标记后面还有别的字节就是对象数据，不算损坏。

## 三个来源（根 `AGENTS.md` §4）

① **AWS 官方文档**：`AmazonS3/latest/userguide/checking-object-integrity-upload.html`（2026-12-10 取的 markdown 版）

- 「Chunked parts」Note：Every chunked upload must end with a final CRLF (such as `\r\n`) to indicate the end of the request.
- 「Trailer chunk format」：unsigned 是 `x-amz-checksum-{{算法}}:{{base64}}\n\r\n\r\n`，或值后直接 `\r\n\r\n`。
- Example 1：trailer chunk（`…{{值}}\n\r\n\r\n`）之后还单列一行 `\r\n // CRLF`。
- Example 1 后的 Note：The usage of the linefeed `\n` at the end of the checksum value might vary across clients.

② **AWS SDK**

- aws-sdk-go-v2 `service/internal/checksum@v1.11.13` `aws_chunked_encoding.go`：全文件只用 `crlf = "\r\n"`；trailer 行以它结尾，再加一个结尾 `crlf`。
- botocore `develop` `botocore/httpchecksum.py` `AwsChunkedWrapper._make_chunk`：`b"0\r\n%s:%s\r\n\r\n"`、`b"%s\r\n%s\r\n"`。

③ **minio-go** `v7@v7.4.1` `pkg/signer/request-signature-streaming-unsigned-trailer.go` `addTrailer`：`名字:值\n`，然后 `\r\n\r\n`。

**结论**：结尾的换行都是 `\r\n`；单独的 `\n` 只出现在校验和值后面，而且只有一个。文档的 Example 1 比三个 SDK 实际写的多一个 `\r\n`。

## 方案

- `config.yaml` 三个字符串字段（Go regexp 语法）：`chunk_sig_regex` / `trailer_regex` / `chunk_size_line_regex`。不写或写空串用内置默认；`LoadConfig` 编译校验，编译不过启动报错。原样使用，不自动补 `^` 或结尾锚。
- 默认 `trailerRe`：`0\r\nx-amz-checksum-[a-z0-9]+:[^\r\n]*\n?(?:\r\n){2,}$`
  - `\r\n\r\n(?:\r\n)*$` 与 `(?:\r\n){2,}$` 等价（用 `\r`、`\n`、`x` 三个字符穷举长度 ≤ 9 的全部 29524 个字符串，0 处差异），取短的。
  - `\r?\n(?:\r\n)+$` 更短但多接受「值后一个 `\n` 加单个 `\r\n`」，文档和 SDK 都没有这种写法，不采用。
- `Checker` 用 `cfg.patterns()` 取编译好的正则；`runProbes` / `probeSinglePut` / `matchFunc` 多带一个 `pat *corruptionPatterns` 参数。包级 `chunkSigRe` / `trailerRe` / `chunkSizeLineRe` 仍是内置默认值的编译结果。
- 配置快照（run.log 的 `=== config ===` 段）打印生效的三条正则。

## 没验证的

- 私有存储落盘的字节在 trailer 标记之后是否可能还有 `\r\n` 以外的字节：未实测。真有的话，结尾锚会漏判。
- S3 是否接受多个 `\n`、或用 `\n` 当行尾的请求体：文档没写，没有实测。

## 回归钉

`TestTrailerRegex`、`TestTrailerRegexMatchesEveryDocumentedEnding`、`TestCheckerSinglePutMarkerNotAtTheEndIsClean`、`TestLoadConfig_CorruptionRegexes`、`TestCheckerUsesTheConfiguredRegexes`、`TestPrintConfigNamesTheCorruptionRegexes`。

## 第二次改动：签名长度不写死，开头探测读 256 字节

同一天稍晚，用户问 `chunk-signature` 是不是一定 64 位。答案是不是，默认正则和探测读取的字节数因此又改了一次。

**三个来源**

① **AWS 官方文档**

- S3 Developer Guide `sigv4-auth-using-authorization-header.html`，`x-amz-content-sha256` 取值表：除了两种 HMAC 的分块上传，还列了 `STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD` 和它的 `-TRAILER` 形式，分块用 `AWS4-ECDSA-P256-SHA256` 签名，产生的是 SigV4A 签名。
- IAM User Guide「Signature Version 4 signing process」：SigV4a 用 `AWS4-ECDSA-P256-SHA256` 指定算法。
- S3 User Guide `checking-object-integrity-upload.html`，「Object body chunk size」：没有规定分块的最大值，但所有分块都小于单次上传的上限 5 GB。

② **AWS SDK**

- AWS SDK for .NET（GitHub main）：`sdk/src/Core/Amazon.Runtime/Internal/Util/ChunkedUploadWrapperStream.cs` 的 `ConstructOutputBufferChunk` 两种分块签名都写。SigV4a 的签名用 `AWS4aSigner.SignBlob` 算出，转成十六进制后用 `*` 补齐到 144 个字符（`V4A_SIGNATURE_LENGTH`）；长度用 `ToString("X")` 写成大写十六进制。
- aws-sdk-go-v2 `v1.48.0`：不写分块签名。
- AWS SDK for Java v2（GitHub master）：`AwsS3V4ChunkSigner` 只有 SigV4 分块签名（`SIGNATURE_LENGTH = 64`）。
- `aws-c-auth`：`source/signing_config.c` 定义了这两个 header 值，`tests/test_chunked_signing.c` 里有 `s_sigv4a_chunked_signing_test`；现在的 CRT S3 客户端（`aws-c-s3` main）里没有发送带签名分块的代码。

③ **minio-go** `v7@v7.4.1`：`pkg/signer/request-signature-streaming.go` 只有 SigV4 分块签名，`signatureStrLen = 64`。

**决定**

- 默认 `chunk_sig_regex` 是 `^[0-9a-fA-F]{1,10};chunk-signature=[0-9a-fA-F*]{32,256}\r\n`。两个上下限是用户定的：签名一栏 32 到 256 个字符，长度一栏最多 10 位。
  - 我起初建议 `{64,144}`，用户决定放宽到 `{32,256}`。已知的签名只有 64（SigV4）和 144（.NET 补齐后的 SigV4a）两种长度，多出来的范围眼下不会多判出任何对象。
  - 我起初把长度上限定在 11 位，是按对象的最大大小 5 TB 算的。用户指出分块头里的数字是这一块数据的字节数，一个分块小于一次上传（5 GB，9 位十六进制），所以不需要 11 位。
- 开头的探测读 256 字节（`chunkHeadWindow`，普通对象的开头和多段对象每个分段的开头），尾部的探测照旧读 128 字节（`trailerWindow`）。
  - 开头要装下整个分块头：.NET 写出的 SigV4a 分块头是 168 字节，长度 10 位时是 173 字节。读 128 字节时头在签名中间被截断，结尾的 `\r\n` 读不到，对象被判干净。
  - 尾部找的是不带签名的 trailer 标记。AWS 用户指南列出的五种 trailer 校验算法里最长的是 sha256，标记是 76 字节（算上了可选的 `\n` 和 Example 1 多出的 `\r\n`），128 字节够用。这一条是用户提出的。
- 不加启动自检。用户 2026-12-10 决定：正则配置只在遇到特殊情况、需要专门处理时才改，正常情况下不会动。

**在 256 字节里能认出的签名长度**

正则要求签名后面紧跟 `\r\n`，而开头只读 256 字节，分块头超过 256 字节就读不到结尾。长度 10 位时签名最长 227 位，长度 5 位时 231 位左右。已知的签名最长 144 位，不受影响。

**没验证的**

- 私有存储收不收 SigV4a 的请求。
- ECDSA 分块头在请求体里的写法只看到了 .NET 这一种实现；别的实现如果不做 `*` 补齐、长度在 138 到 144 位之间，正则同样认得。

**回归钉**

`TestChunkSigRegex`、`TestCheckerHeadProbeHoldsALongChunkHeader`、`TestCheckerTailProbeReads128Bytes`、`TestCheckerMultipartPartHeadHoldsALongChunkHeader`。四处故意改坏（签名改回固定 64 位、开头改回 128、尾部改成 256、去掉长度的位数上限）都被抓住。

## 第三次改动：一轮只编译一组正则，三个名字就是这一组的字段名

**起因**：用户问 `chunkSigRe` 这个变量还有没有用。第一次改动之后，判定代码从配置取正则，每个检查 worker 启动时各编译一份（默认 16 个 worker，一轮一共 54 个正则对象）；原来的三个包级变量 `chunkSigRe` / `trailerRe` / `chunkSizeLineRe` 留在原处，只有三个测试还在用。改动之前整个进程只有这三个正则对象，所有 worker 共用。

**现在的做法**

- 三个包级变量删除。它们是 `corruptionPatterns` 的三个字段，字段名不变，仍是 `chunkSigRe` / `trailerRe` / `chunkSizeLineRe`。
- `LoadConfig` 编译一组，存在 `Config.corruption`；`cfg.patterns()` 返回这一组，每个 `Checker` 和配置快照用的都是它。一轮运行只有这三个正则对象。
- 不经 `LoadConfig` 构造的 `Config`（测试）没有这一份，`cfg.patterns()` 每次调用现编译，和第一次改动之后的行为相同。
- 测默认正则的三个测试（`TestChunkSigRegex`、`TestTrailerRegex`、`TestTrailerRegexMatchesEveryDocumentedEnding`）改为测「配置里没写时运行实际用的那一条」。

**用户的两个决定（2026-12-10）**

- `AGENTS.md` 保留这三个名字，不换成配置项的名字。
- 这三个名字同时是代码里这一组实例的字段名，这样搜名字就能找到配置里的正则实例和所有使用它的地方。

**共用一组正则是安全的**

Go 1.27.1 的 `src/regexp/regexp.go` 在 `Regexp` 类型上方写明：A Regexp is safe for concurrent use by multiple goroutines, except for configuration methods, such as [Regexp.Longest]. 本工具不调用 `Longest`。

**回归钉**

`TestARunSharesOneSetOfRegexes`。
