# 签名时不折叠请求头值里的连续空格（2026-12-25）

## 1. 要做的事

用户的存储有一个开关：打开（默认）时，存储验签把请求头的值里连续的空格折成一个；关闭时只去掉两端的空格，中间原样。aws-sdk-go-v2 签名的规则是「去两端空白、连续空格折成一个」（`aws/signer/v4/v4.go:465`），和存储「打开」一致。

工具对接的节点有的关着这个开关。带连续空格的值（自定义元数据 `a  b`、`Cache-Control` 里逗号后两个空格等）上传时，工具按折叠后的值签名，存储按不折叠的值验签，签名对不上，这一行记 `stage=upload`。

用户 2026-12-25 定：工具加一个兜底配置项 `sigv4_collapse_spaces`，默认 `true`（折叠，和存储的默认一致）；写 `false` 时，工具对带连续空格的值按不折叠重算签名（对应存储开关关闭的节点）。

## 2. 做法

`NewAWSClient` 多一个可选的 API option 列表。`sigv4_collapse_spaces` 为 `false` 时给客户端加一个 Finalize 中间件，插在 SDK 的签名中间件（`Signing`）之后：

1. 解析 `Authorization` 头里的 `SignedHeaders`。
2. 逐个看签名头的值：SDK 的清理（去两端空白、连续空格折成一个）会改动任何一个值，就重算签名；否则请求一个字节都不动，SDK 的签名原样用。
3. 重算：规范请求的路径、查询串、签名头列表、日期、作用域、签名密钥都按 SDK 的规则来，只有值的清理换成「只去两端空白」。把 `Authorization` 里的 `Signature=` 换掉。

请求头上实际发的值不变，存储保存的元数据不变。

## 3. 不做的事

- 不手工构造请求。请求的路径、查询串、请求头、请求体还是 SDK 发的，只换签名。
- 不改读请求。读请求的签名头里没有带连续空格的值，中间件不会触发。
- 不新增汇总数字和结果文件。

## 4. 要改的地方

- `config.go`：`sigv4_collapse_spaces`（布尔，默认 true），配置快照里打印。
- `s3client.go`：`NewAWSClient` 多一个可选的 API option 列表参数。
- 新文件 `sigv4_spaces.go`：API option、中间件、重算签名的函数。
- `main.go`：`newWorker` 按配置传 option。
- 测试：新文件 `sigv4_spaces_test.go`、`config_test.go`。
- 文档：`README.md`、`AGENTS.md`、`config.yaml`。

## 5. 没验证的

- 私有存储「关闭」那一档的验签规则只按用户的描述实现（去两端空格、中间不折叠）。实现后要在存储上用一个带两个空格的元数据值实测一次。
- 制表符等非空格空白：SDK 不折叠它们，中间件也不动它们，两边一致。

## 6. 依据

- **AWS 文档**：IAM 用户指南「Create a signed AWS API request」：规范请求头的值要去两端空格，连续空格折成一个。
- **aws-sdk-go-v2 v1.48.0**：`aws/signer/v4/v4.go` 的 `buildCanonicalHeaders`（第 465 行）和 `Build`（第 143 行起）；`internal/v4/util.go` 的 `StripExcessSpaces`、`EncodeQuery`；`internal/v4/host.go` 的 `SanitizeHostForHeader`。
- **minio-go v7.3.0**：`pkg/signer/utils.go:60` 的 `signV4TrimAll`（折叠所有空白；工具不用它）。
