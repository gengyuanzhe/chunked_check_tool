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
