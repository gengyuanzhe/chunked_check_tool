# 备份上传的六个内容头不参与签名（2026-12-29）

## 1. 要做的事

用户的存储（Java + C 底层）验签时把签名头的值做 ISO-8859-1 → UTF-8 转码（连续空格照标准 SigV4 折成一个，不去空格），和 aws-sdk-go-v2 按标准算出来的签名对不上；值里有非 ASCII 字节时才会这样，ASCII 的值转码后不变。`Content-Disposition`、`x-amz-meta-*`、`x-amz-website-redirect-location` 这三个头存储能正常处理特殊字符，其余的签名头不能。

备份流程因此被拒：源对象的 `Expires` 是 `说明`，存储在 HEAD 里返回非法 UTF-8（`e8 20 20 20 20 e6 98 8e`），工具原样发回去，存储验签时一转码就对不上（403 `SignatureDoesNotMatch`，这一行记 `stage=upload`）。2026-12-29 用一次抓包核对过：存储在 403 应答的 `StringToSign` 里给出的规范请求哈希，等于把 `Expires` 的值转码之后的规范请求的哈希，和标准算法算出来的不一样。

AWS 文档一处说签名只要求 `host` 和 `x-amz-*`，另一处说有 `Content-Type` 就必须签（见 §6）。所以加一个配置项 `sigv4_sign_content_headers`，默认 `true`（和现在一样全签）；写 `false` 时，备份上传的六个标准内容头（`Content-Type`、`Cache-Control`、`Content-Disposition`、`Content-Encoding`、`Content-Language`、`Expires`）照旧发到请求上，但不参与签名。

## 2. 做法

用户 2026-12-29 选「签名之后再把头加到请求上」：

- `PutObjectStream`、`CreateMultipart` 在开关为 `false` 时不再把这六项放进 SDK 的输入结构（`Expires` 也不再走 `withRawExpires`）。
- 一个 per-call option 加两个中间件：
  1. Serialize 步骤末尾（SDK 序列化之后、签名之前）：删掉 SDK 给流式请求体补的默认 `Content-Type: application/octet-stream`。
  2. Finalize 步骤里 `Signing` 之后：把源对象有值的头写上去，空的不写。
- `content-length`、`x-amz-*` 照旧签。其它请求（扫描、重查、读标签、读访问权限、写访问权限、清单归档）一个字节不变。

请求头上实际发的值不变。源对象没有 `Content-Type` 时请求上就没有这个头（今天带的是 SDK 的默认值）。

## 3. 不做的事

- 不重算签名：不解析 `Authorization`，不改 `sigv4_spaces.go`。
- 不改读请求和写访问权限的请求。
- 不新增汇总数字和结果文件；行格式不变。

## 4. 要改的地方

- `config.go`：`sigv4_sign_content_headers`（布尔，`LoadConfig` 预设 true）。
- `main.go`：配置快照里打印这一项。
- `s3client.go`：per-call option 和两个中间件；`PutObjectStream`、`CreateMultipart` 按开关拼输入。
- 测试：`s3client_content_headers_test.go`、`main_backup_test.go`、`config_test.go`。
- 文档：`README.md`、`AGENTS.md`、`config.yaml`。

## 5. 没验证的

- 私有存储是否接受「头在请求上、但不在 SignedHeaders 里」，以及不签名的头是否照样保存。要在存储上用一个小清单试，对象要带 `Content-Type`：AWS 文档对 `Content-Type` 是否必须进签名有两句互相矛盾的话（§6），存储若照「有就必须签」那句办，带 `Content-Type` 的上传会 403。
- 源对象没有 `Content-Type` 时，备份对象上存储给的默认值是什么。
- 存储对那三个头以外的签名头是否都转码：只核对过 `Expires` 一个头。
- 本地 minio 接受不签名的六个头并原样保存（2026-12-29 独立审查时测的）；minio 不是私有存储。

## 6. 依据

- **AWS 文档**：IAM 用户指南「Create a signed AWS API request」的 CanonicalHeaders 一节有两句互相矛盾的话。一句是 *CanonicalHeaders list must include the following: HTTP host header. If the Content-Type header is present in the request, you must add it to the CanonicalHeaders list. Any x-amz-* headers that you plan to include in your request must also be added.*；另一句是 *You must include the host header (HTTP/1.1) or the :authority header (HTTP/2), and any x-amz-* headers in the signature. You can optionally include other standard headers in the signature, such as content-type.*。S3 开发者指南「Signature Calculations for the Authorization Header: Transferring Payload in a Single Chunk」的 CanonicalHeaders 一节要求的是 `host`、有 `Content-MD5` 就必须加、`x-amz-*`；同页的 Note 说 *the host header and all x-amz-* headers, excluding x-amz-content-sha256, are required*。按根 `AGENTS.md` §4 两句都记下：工具按「可选」那句做，存储照哪句办要在存储上试。
- **aws-sdk-go-v2 v1.48.0**：`aws/signer/v4/v4.go` 的 `buildCanonicalHeaders` 签 `host`、`content-length` 和除 `IgnoredHeaders` 外的所有头，没有缩小 SignedHeaders 的开关；`smithy-go` v1.28.9 的 `transport/http/protocol/internal/httpbinding/serializer.go` 的 `setBody` 在序列化阶段补默认 `Content-Type`；`aws/retry/middleware.go` 每次尝试先克隆请求、再跑签名之后的步骤。
- **minio-go v7.0.91**：`pkg/signer/request-signature-v4.go` 的 `getSignedHeaders` 签除三个头以外的所有头，同样没有开关。
