# AGENTS.md — 私有存储约定

本仓库下所有工具（`chunked_check_tool`、`delete_marker_list_tool`、`delete_marker_cleanup_tool`、`list_only`、`list_sub`、`verify_tool`、`data_generator`、`aws_chunked_uploader`）都对接同一台**私有 S3 存储**。这里只记录这台存储上**与标准 S3 不一致、或尚未验证**的行为约定，按需补充。其他行为一律按 S3 规范建模。

换服务端、或得知服务端行为有变时，先对照本表再动代码。

## 1. 与标准 S3 不一致的行为约定

| 事实 | 代码义务 |
|---|---|
| 桶名可以短于 3 个字符（例：`ab`） | 用 aws-sdk-go-v2 + `UsePathStyle: true`，**不要引入 minio-go**（它在客户端就按 3–63 规则拒绝短桶名） |
| 签名校验覆盖 `x-amz-*` 和 `x-obs-*` 两类前缀（标准 SigV4 只强制 `x-amz-*`） | 自定义 header 一律不以 `x-` 开头；内部修复专用 header 用 `internal-` 前缀（SigV2/V4 下允许不签名） |
| LIST 带 `internal-list-mp-offset: true` 时改写多段 ETag：`<md5>-N` → `<md5>-<partcnt>-<off0>\|<off1>\|...`，`off_i` 是第 i 段在落盘字节里的物理起始偏移 | 解析时校验 md5 是 32 位 hex、offset 个数 = partcnt、`off_0 = 0`、严格递增、每个 `off_i ≤ Size`；该 header 只挂 LIST 调用，HEAD/GET/PUT 不带 |
| `Owner.ID` 非空时为 `[a-z0-9]+` | 不做 URL 编解码，原样读写；owner 为空落 `_unknown/` |
| **普通 LIST（带 delimiter）翻页**：`IsTruncated=true` 的页一定带 `NextMarker`，不会出现「截断了却没有游标」。用户 2026-11-28 告知 | `NextMarker` 为空就是列表结束；不要为「截断却无游标」加报错或重试。`NextMarker` 不带结尾 `/` 不是常态，是服务端 bug 的症状，见 §5 |
| **trailer 类多段上传报错不落盘**：trailer 类编码（`STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER`、`STREAMING-UNSIGNED-PAYLOAD-TRAILER`）作为**多段 part** 上传时报错、对象不落盘；**但单次 PUT 走 trailer 编码仍能成功落盘** | `trailerRe` 只覆盖单次 PUT 场景（普通对象的 whole-object / tail 探测），不覆盖多段（多段 part 不可能是 trailer 上传，故多段探测只跑 `chunkSigRe`）。`trailerRe` 不能删——单次 PUT 的 unsigned-trailer 损坏只能靠它抓。行为约定，机制未深究；服务端若修需重测 |
| **验签时请求头值里的连续空格**：存储有个开关。打开（默认）时把值里连续的空格折成一个再验签，和标准 SigV4、aws-sdk-go-v2 一致；关闭时只去两端的空格、中间不折叠。用户 2026-12-25 告知；一份 `endpoints` 里的节点开关状态相同 | 用 aws-sdk-go-v2 签名上传时，值里带连续空格（自定义元数据 `a  b`、`Cache-Control` 里逗号后两个空格）在关着开关的存储上会被拒（403 `SignatureDoesNotMatch`）。`chunked_check_tool` 的 `sigv4_collapse_spaces` 与之对应：默认 `true`（折叠），写 `false` 时对这类值按不折叠重算签名（见它自己的 `AGENTS.md` 不变量 21）。标签不受影响：空格编码成 `%20`。minio-go 折叠所有空白，比 SDK 更激进 |
| **验签时签名头的值里有非 ASCII 字节**：存储把值做 ISO-8859-1 转码（不去空格；连续空格照标准 SigV4 折成一个），和 aws-sdk-go-v2 按标准算的签名对不上（403 `SignatureDoesNotMatch`）；ASCII 的值转码后不变，没有问题。`Content-Disposition`、`x-amz-meta-*`、`x-amz-website-redirect-location` 这三个头存储能正常处理特殊字符，其余的签名头不能。用户 2026-12-29 告知；转码这一步用一次 403 应答核对过（应答里的 `StringToSign` 哈希等于把 `Expires` 的值按 ISO-8859-1→UTF-8 转码、连续空格折成一个之后的规范请求的哈希），其余按用户的描述，没有实测记录 | 不要把非 ASCII 字节放进这三个头以外的签名头的值里；放不进去就干脆别签这个头（AWS 文档对 `Content-Type` 是否必须签名有两句互相矛盾的说法，见 `chunked_check_tool/AGENTS.md` 不变量 33）。`chunked_check_tool` 的 `sigv4_sign_content_headers` 与之对应：默认 `true`（全签），写 `false` 时备份上传的六个标准内容头照旧发到请求上、但不进 SignedHeaders（见它自己的 `AGENTS.md` 不变量 33）。SDK 给每个请求都签的 `amz-sdk-invocation-id`、`amz-sdk-request` 是纯 ASCII，不受影响 |

## 2. 实测过、行为标准

- **HEAD + Range**：2026-11-23 实测，range 能满足时 `Content-Length` 等于 range 长度，与 S3 规范一致。此前 2026-09-08 backup 整批失败时记的「HEAD+Range 回 `Content-Length: 0`」是当时为解释症状做的**推断**，没有实测证据，不要再当事实引用。

## 3. 没验证过、依赖前必须先实测

- **`encoding_type_url` 开启后 marker 怎么回传**（V1 翻页）。客户端回传 marker 应该是「解码后的原始 key」（minio 做法）还是「编码值原样回传」（AWS 文档写法），两种服务端实现互斥，选错会漏扫对象。当前各工具按 minio 做法实现。在私有存储上启用之前，先用小 `max_keys` 跑多页实测。
- **以 `/` 结尾的 key 在 `delimiter=/` 重列时还在不在**。姊妹工具 delete_marker_list_tool 在 `ListObjectVersions` 上实测到偏差：`delimiter=/` 列举时以 `/` 结尾的 key 被归入 `CommonPrefixes`，再用该前缀 + `delimiter=/` 重列时，这个 key 本身**不**返回（标准 S3 会作为一条记录返回）。`ListObjects` 上没测过——启用前同样要实测。
- **存储的验签开关关闭时**（只去两端的空格、中间不折叠）：`chunked_check_tool` 的 `sigv4_collapse_spaces: false` 按这个说法实现，只在按说法写的验签桩上验证过，私有存储上没有实测。依赖前用一个带两个空格的元数据值在存储上试一次。

## 4. 工作方法

- **本地 minio ≠ 私有存储**。本地冒烟和集成测试跑的都是本地 minio，能证明「客户端逻辑自洽 + minio 语义」，证明不了私有存储的行为。涉及分页、编码、游标的改动，上生产前先在私有存储上实测。
- **服务端在持续修 bug，记下的「怪癖」会过期**。引用某条 quirk 之前先重测；记录时把**症状**（看到了什么）和**机制诊断**（为什么）分开写，没实测过的机制标明是推断。
- **工具自身不做历史版本兼容**。本工具是单机运维工具，不是给外部长期消费的库；改配置字段/文件格式/接口时，**不要**加 retired-field guard、旧格式兼容、迁移提示等回溯代码——旧配置/旧文件直接报错或失效即可，由使用者重新生成。代码里不保留对已删配置项/已删代码路径的检测守卫。
- **回答 S3 的问题、开发相关工具之前，先调研三个来源**（用户 2026-12-10 提出）：① AWS 官方文档；② AWS SDK（本仓库的工具大多用 aws-sdk-go-v2，`data_generator` 用 minio-go）；③ minio SDK（minio-go）。三个都看过、汇总之后再下结论或动手，回答里逐个写明每个来源的说法和位置（文档的页面和小节、源码的文件和函数；SDK 源码在模块缓存里，`go env GOMODCACHE`，版本以各工具的 `go.mod` 为准）。来源之间不一致时——文档允许的写法多于某个 SDK 实际写出的——按文档允许的**全部**写法来设计，并列出每个 SDK 实际写的是哪一种；查不到的来源如实说明，不用推测代替。这三个来源说的是客户端怎么发、AWS 怎么收，私有存储自己的行为仍要单独实测（见本节第一条）。起因：`chunked_check_tool` 的 `trailerRe` 只对照了 aws-sdk-go-v2 一种写法，漏掉了 AWS 文档同样允许、minio-go 实际在写的带 `\n` 的 trailer 尾部，这类损坏对象被判成正常（`86b16d9` 修复）。

## 5. 已知服务端 BUG（设计时考虑项）

服务端存在以下**已确认的 BUG**，不是存储的"行为约定"——它是 bug，未来会被修。但在它存在期间，开发工具选方案时要把它考虑进来：两个方案都能完成任务时，优先选与该 bug 兼容的；如果选中的方案与该 bug 不兼容，**必须明确告诉用户**，由用户决定是否接受。

- **aws-chunked 上传落盘为原始字节**：PUT 请求处理未正确解析 `X-Amz-Content-Sha256` header，把 `STREAMING-AWS4-HMAC-SHA256-PAYLOAD` / `-TRAILER` / `STREAMING-UNSIGNED-PAYLOAD-TRAILER` 三类 streaming 上传的分帧格式 + trailer + 签名全部当作原始 body 字节流落盘。**后果**：备份/中转上传如果走 aws-chunked，落盘的就不是用户字节，备份本身会制造损坏。**驱动的设计选择**：中转上传一律带 `withUnsignedPayload`（裸 body + `x-amz-content-sha256: UNSIGNED-PAYLOAD`，不出现 aws-chunked 分帧），字节保真由 ETag 终验把关。详见 `chunked_check_tool/AGENTS.md §1.1`。
- **LIST 页被提前截断**：**症状**——某一页返回的条目数少于请求的 `max_keys`（对象数；带 delimiter 时是对象 + 公共前缀），同时 `IsTruncated=true`。出 bug 时，这一页的 `NextMarker` 如果落在目录上，还不带结尾的 `/`（正常时带）。服务端分页出 bug 时就是这个表现，平时不会出现（用户 2026-11-28 告知）。**机制**未诊断。`chunked_check_tool` 由 `checkShortResponse` 识别（条目数 + `IsTruncated`）：把告警写进 `list_failed.log`（`short response while truncated`，带 `returned` 和 `max_keys`），再按该页的 `NextMarker` 续列，`NextMarker` 原样使用、不补 `/`（按 S3 的 marker 语义推断，未在私有存储上实测：补上 `/` 会跳过排序在 `c` 和 `c/` 之间的 key，例如 `c.txt`；原样使用最多让 `c/` 在下一页再出现一次，不会漏）。排查「漏扫」「扫不完」时，先看 `list_failed.log` 里有没有这条告警。
