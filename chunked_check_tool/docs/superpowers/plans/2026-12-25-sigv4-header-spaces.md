# 签名时不折叠请求头值里的连续空格 实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 配置项 `sigv4_collapse_spaces`（默认 true）；写 `false` 时，工具对签名头里带连续空格的请求按不折叠的值重算签名，让存储开关关闭的节点也能验过。

**Architecture:** `NewAWSClient` 多一个可选的 API option 列表。`sigv4_collapse_spaces` 为 false 时加一个 Finalize 中间件，插在 SDK 的签名中间件（`Signing`）之后：签名头的值里没有 SDK 的清理会改动的内容时不动请求；有的话按 SDK 的规则重算规范请求，只把值的清理换成「去两端空白」，替换 `Authorization` 里的 `Signature=`。

**Tech Stack:** Go 1.27，aws-sdk-go-v2（`smithy-go` v1.28.9 的 `middleware`、`transport/http`），`gopkg.in/yaml.v3`。

**Spec:** `../specs/2026-12-25-sigv4-header-spaces-design.md`

## Global Constraints

- 不新增汇总数字、结果文件；行格式不变。
- 不做旧格式兼容，不加已删配置项的守卫（根 `AGENTS.md` §4）。
- 新的请求不设自己的超时（不出现 `context.WithTimeout` / `WithDeadline`）。
- 不手工构造请求：路径、查询串、请求头、请求体还是 SDK 发的，只换签名。
- 注释别写太多：每个函数一两句，测试用例靠名字表达；格式和取舍写进 `AGENTS.md`、`README.md` 各一处。
- 不跑不带参数的 `go fmt`；只对新建的文件跑 `gofmt -w <文件>`。
- 每个任务单独提交到 `main`，不 push；`git add` 只加本任务列出的文件。提交信息用英文。
- Go 命令在 `chunked_check_tool/` 下执行，`git` 命令在仓库根执行。Go 二进制是 `/Users/gengyuanzhe/sdk/go1.27.1/bin/go`。
- 每个任务做完跑 `go test . -count=1`；最后一个任务做完跑 `go test -race ./...`。

## Review Focus

- 签名头的值里没有连续空格、两端也没有空白时，请求一个字节都不动（Task 1 `TestSigV4SpacesLeavesTheSDKSignatureAlone`）。
- 值里有连续空格时：请求头上的值不变（还是两个空格），只有签名重算（Task 1 `TestSigV4SpacesResignsAValueWithConsecutiveSpaces`）。
- 开关关掉时行为和现在完全一样（Task 1 `TestLoadConfig_SigV4CollapseSpaces` 默认 true）。

---

### Task 1: 配置项、中间件和重算签名

**Files:**
- Create: `sigv4_spaces.go`
- Create: `sigv4_spaces_test.go`
- Modify: `config.go`（`Config` 字段、`LoadConfig` 的预设默认）、`main.go`（`printConfig` 的快照行、`newWorker` 传 option）、`s3client.go`（`NewAWSClient` 的参数）
- Test: `config_test.go`、`sigv4_spaces_test.go`

**Interfaces:**
- Consumes: `NewAWSClient`（`s3client.go`）、`Config`（`config.go`）。
- Produces:

```go
// config.go
Config.SigV4CollapseSpaces bool `yaml:"sigv4_collapse_spaces"` // LoadConfig pre-sets true; a hand-built Config keeps false

// s3client.go
func NewAWSClient(endpoint, ak, sk string, secure bool, dialTimeout, headerTimeout time.Duration, apiOptions ...func(*middleware.Stack) error) (*s3.Client, error)

// sigv4_spaces.go
func withoutSpaceCollapsing(sk string) func(*middleware.Stack) error // the API option; inserts keepSpacesSigner behind "Signing"
func sigV4Options(collapse bool, sk string) []func(*middleware.Stack) error // nil when collapse is set, the one option otherwise
```

- [ ] **Step 1: 写失败的测试**

`config_test.go` 的 `TestLoadConfig_SigV4CollapseSpaces`（文件里没有这个键 → `true`；`sigv4_collapse_spaces: true` → `true`；`false` → `false`）和 `TestPrintConfigNamesTheSigV4CollapseSpacesSwitch`（快照里有 `sigv4_collapse_spaces`）。

`sigv4_spaces_test.go` 里有一个独立的验签函数 `storageVerifies(r *http.Request, sk string, collapse bool) bool`：按存储的规则重算签名（collapse 为 true 时值做「去两端空白、连续空格折成一个」，false 时只去两端空白），和 `Authorization` 里的签名比。它不调用 `sigv4_spaces.go` 的任何函数。桩服务器用它决定回 200 还是 403。

- `TestSigV4SpacesLeavesTheSDKSignatureAlone`：表驱动，八种请求各发两遍——一遍用标准客户端，一遍用带 `withoutSpaceCollapsing` 的客户端——对着同一个「折叠」模式的桩服务器：HEAD、LIST（marker 和 prefix 带空格和中文）、`GET ?tagging`、`GET ?acl`、PutObject（元数据值里一个空格）、CreateMultipartUpload、UploadPart、PutObjectAcl（正文带换行和缩进）。两种客户端都回 200。同一张表再对着「不折叠」模式的桩服务器跑一遍，也都回 200。
- `TestSigV4SpacesResignsAValueWithConsecutiveSpaces`：PutObject 带 `x-amz-meta-note: a  b` 和 `Cache-Control: max-age=3600,  must-revalidate`。四个子测试：标准客户端 × 折叠桩 → 200；标准客户端 × 不折叠桩 → 403；带 option 的客户端 × 不折叠桩 → 200，且桩服务器看到的 `x-amz-meta-note` 还是 `a  b`；带 option 的客户端 × 折叠桩 → 403（说明为什么它是开关）。
- `TestSigV4SpacesSkipsUnsignedOrForeignAuthorization`：`Authorization` 不是 `AWS4-HMAC-SHA256`、缺 `X-Amz-Date` 或缺 `X-Amz-Content-Sha256` 时，中间件不改这个头（直接调 `resignWithoutCollapsing` 断言头没变）。

- [ ] **Step 2: 跑测试确认失败**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test . -run 'SigV4Spaces|TestLoadConfig_SigV4|TestPrintConfigNamesTheSigV4' -count=1`
Expected: FAIL（编译错误：`withoutSpaceCollapsing` 未定义、`NewAWSClient` 的参数个数不对、`cfg.SigV4CollapseSpaces` 未定义）。

- [ ] **Step 3: 实现**

`config.go`：加字段；`LoadConfig` 在 `yaml.Unmarshal` 之前 `cfg.SigV4CollapseSpaces = true`。`main.go`：`printConfig` 多打一行 `sigv4_collapse_spaces`；`newWorker` 调 `NewAWSClient` 时传 `sigV4Options(cfg.SigV4CollapseSpaces, cfg.AK, cfg.SK)...`。

`s3client.go`：`NewAWSClient` 的参数表末尾加 `apiOptions ...func(*middleware.Stack) error`，放进 `s3.Options.APIOptions`（已有的调用不用改）。

`sigv4_spaces.go`：
- `keepSpacesSigner`（`middleware.FinalizeMiddleware`，ID `KeepHeaderSpaces`）：`HandleFinalize` 取 `in.Request.(*smithyhttp.Request)`，调 `resignWithoutCollapsing`，再 `next.HandleFinalize`。
- `resignWithoutCollapsing(r *http.Request, ak, sk string)`：解析 `Authorization`（`AWS4-HMAC-SHA256 Credential=AK/<作用域>, SignedHeaders=a;b, Signature=<hex>`）；不是这个形状、或缺 `X-Amz-Date`、缺 `X-Amz-Content-Sha256` 就直接返回。取每个签名头的值（`host` 用 `r.Host`，为空用 `r.URL.Host`；`content-length` 在 `r.ContentLength > 0` 时用它，否则用头；其余用 `r.Header.Values(name)`，多条用逗号连）。只要有一个值 `strings.TrimSpace(collapseSpaces(v)) != v`（`collapseSpaces` 只处理 0x20：去两端、连续折成一个），就重算：规范请求 = 方法、路径（`r.URL.EscapedPath()`，空则 `/`）、查询串（每个名字和值各自 `url.QueryEscape` 后把 `+` 换成 `%20`，按编码后的名字、再按值排序，`k=v` 用 `&` 连）、规范头（`名字:值\n`，值只做 `strings.TrimSpace`）、签名头列表（`;` 连）、`X-Amz-Content-Sha256`，六段用 `\n` 连；待签串 = `AWS4-HMAC-SHA256`、日期、作用域、规范请求的 SHA-256 十六进制；签名密钥 = 四次 HMAC-SHA256（`AWS4`+sk、日期、区域、服务名、`aws4_request`），区域和服务名取自作用域；签名 = HMAC 的十六进制。替换 `Authorization` 头。

- [ ] **Step 4: 跑测试确认通过**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test . -count=1`
Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add chunked_check_tool/sigv4_spaces.go chunked_check_tool/sigv4_spaces_test.go chunked_check_tool/config.go chunked_check_tool/config_test.go chunked_check_tool/main.go chunked_check_tool/s3client.go
git commit -m "feat(s3client): a switch signs header values without collapsing their consecutive spaces"
```

---

### Task 2: 文档

**Files:**
- Modify: `README.md`（`## 配置` 的示例和字段表）
- Modify: `AGENTS.md`（不变量 21 加一段；§3 的 `config.go`、`s3client.go` 行和 `sigv4_spaces.go` 的新行；§5 配置表）
- Modify: `config.yaml`

**Interfaces:**
- Consumes: Task 1 的最终行为。
- Produces: 无。

- [ ] **Step 1: 改 `README.md`**

`## 配置` 的示例加 `sigv4_collapse_spaces: true`，字段表加一行：`sigv4_collapse_spaces` | `true` | 签名时是否把请求头的值里连续的空格折成一个。标准 S3 和存储的默认都是折叠；存储关着这个开关的节点上写 `false`，工具对带连续空格的值按不折叠重算签名（只改签名，请求头上的值不变）。

- [ ] **Step 2: 改 `AGENTS.md`**

不变量 21 加一段：存储的验签开关、`sigv4_collapse_spaces` 的含义和默认值、中间件的位置和「只在 SDK 的清理会改动值时重算」、测试名。§3 加 `sigv4_spaces.go` 的行；`config.go`、`s3client.go` 的行跟着改。§5 配置表加 `sigv4_collapse_spaces`（默认 `true`）。

- [ ] **Step 3: 改 `config.yaml`**

加 `sigv4_collapse_spaces: true` 和两行注释。

- [ ] **Step 4: 跑全量测试**

Run: `/Users/gengyuanzhe/sdk/go1.27.1/bin/go test -race ./...`
Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add chunked_check_tool/README.md chunked_check_tool/AGENTS.md chunked_check_tool/config.yaml
git commit -m "docs: the switch that signs header values without collapsing their consecutive spaces"
```
