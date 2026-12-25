# chunked_check_tool 备份时带上对象元数据的设计文档（2026-12-24）

> 2026-12-25 起读回核对已实现（配置开关 `verify_backup_metadata`，默认开），见 `2026-12-25-backup-verify-design.md`；下文「不做上传之后的读回核对」「先不做」是 2026-12-24 的决定。

现在备份只保留对象的字节和对象名。这份文档讲备份一个对象时怎样把它其余的元数据也带到备份对象上，使以后能直接从备份对象恢复。

## 1. 要解决的事

备份一个对象现在是三步：HEAD 源对象取 ETag 和大小，下载后上传到备份桶，比较两边的 ETag。上传请求里和内容有关的请求头只有 `Content-Type`，而且是 SDK 替工具填的默认值 `application/octet-stream`。源对象上的其余元数据，备份对象上都没有。

举个例子。源桶里有一个损坏的对象 `photos/2026/a.jpg`：

- 内容类型是 `image/jpeg`，缓存策略是 `max-age=3600`
- 有一项自定义元数据 `x-amz-meta-batch: 20261220`
- 有两个标签：`env=prod`、`owner=team-a`
- 访问权限（ACL）是：对象主人拥有全部权限，账户 B 可以读

现在备份出来的 `photos/2026/a.jpg` 内容是相同的字节，但内容类型变成了 `application/octet-stream`，自定义元数据、标签、访问权限都没有。以后从备份对象恢复时，这些信息找不回来。

这次要做的：备份时把下面这些信息读到，写到备份对象上。

- 八项内容信息：内容类型、缓存策略、下载时的文件名、内容编码、语言、缓存过期时间、自定义元数据、网页跳转地址
- 标签
- 访问权限（ACL，一张名单，写明哪个账户或哪类用户能对这个对象做什么）

用户 2026-12-24 定的范围：标签和访问权限都要处理；存储类型和对象锁不处理。

## 2. 带哪些，不带哪些

| 元数据 | 例子 | 这次 |
|---|---|---|
| 内容类型 `Content-Type` | `image/jpeg` | 带 |
| 缓存策略 `Cache-Control` | `max-age=3600` | 带 |
| 下载时的文件名 `Content-Disposition` | `attachment; filename="a.jpg"` | 带 |
| 内容编码 `Content-Encoding` | `gzip` | 带 |
| 语言 `Content-Language` | `zh-CN` | 带 |
| 缓存过期时间 `Expires` | `Wed, 21 Oct 2026 07:28:00 GMT` | 带 |
| 自定义元数据 `x-amz-meta-*` | `x-amz-meta-batch: 20261220` | 带 |
| 网页跳转地址 `x-amz-website-redirect-location` | `/index.html` | 带 |
| 标签 `x-amz-tagging` | `env=prod&owner=team-a` | 带 |
| 访问权限（ACL） | 账户 B 可以读 | 带 |
| 存储类型 `x-amz-storage-class` | `STANDARD_IA` | 不带，备份对象用备份桶的默认类型（用户 2026-12-24 定） |
| 对象锁（保留期、法律保留） | 保留到 2027-01-01 | 不带（用户 2026-12-24 定） |
| 加密设置 `x-amz-server-side-encryption*` | `AES256` | 不带，理由见第 4 节 |
| 最后修改时间、版本号、对象归谁 | — | 带不了，写入时由存储重新生成或重新决定 |
| 校验值、生命周期过期时间、复制状态 | — | 不用带，由字节或桶上的配置决定 |

## 3. 这次不做的事

- **不做恢复**（把备份对象写回源桶）。这次的改动让备份对象上带着恢复需要的信息；恢复本身是另一件事。
- **不在上传请求里带访问权限**（`x-amz-acl`、`x-amz-grant-*`）。访问权限只在上传之后用 PutObjectAcl 写（用户 2026-12-24 定）。
- **不改结果文件的格式。** `backup_ok.txt`、`backup_failed.txt`、`mismatch.txt` 的行还是清单里原始的那一行。元数据都在备份的时候现读，不写进文件。
- **不改清单、行号记录（`backup_checkpoint.txt`）和补完的规则。**
- **不新增配置项，不新增汇总里的数字。**
- **不改上传正文的发送方式。** 上传仍然是 `UNSIGNED-PAYLOAD` 加原始字节（AGENTS.md 不变量 21）。
- **不改 `-check-file` 的行为。** 它也调用取 ETag 和大小的那个函数，只跟着改调用处。
- **不做上传之后的读回核对**（用户 2026-12-24 定，先不做）。第 6 节留着，以后要做时按它做。
- **不把内部存储的地址和账户编号写进仓库的任何文件。**

## 4. 考虑过的做法

**元数据从哪里取。**

- 扫描时把元数据记进结果文件，备份时从文件里读。结果文件的行格式要改，文件会变大；行里记的是扫描那一刻的元数据，对象之后被改过就对不上。
- 备份时现读。备份前本来就要对源对象做一次 HEAD，ETag 和清单行一样才继续，所以这次 HEAD 读到的元数据属于清单行描述的那个对象。选这个。八项内容信息都在这次 HEAD 里，不多发请求。

**标签怎么写。**

- 上传时用请求头 `x-amz-tagging` 带上，多段对象写在创建分段上传的请求里。不多发请求，对象存进去时就带着标签。选这个（用户 2026-12-24 确认）。
- 上传之后再调一次 PutObjectTagging。每个对象多一次请求，没有好处。

**标签什么时候读。**

- 每个对象都调一次 GetObjectTagging。不依赖 HEAD 里的标签个数。
- 只在 HEAD 返回 `x-amz-tagging-count` 时才读。没有标签的对象省一次请求。代价是：存储有标签却不返回这个头时，标签会漏掉，工具也发现不了。
- 选第二种（用户 2026-12-24 定）。内部存储的实测支持它：带标签的对象 HEAD 返回 `x-amz-tagging-count: 2`，没有标签的对象不返回这个头（第 10 节）。

**访问权限怎么写。**

- 上传时用请求头带上（预设的 `x-amz-acl`，或者逐条写授权的 `x-amz-grant-*`）。内部存储支持这种写法（第 10 节），但要把读到的名单逐条转换成请求头。
- 上传之后调 PutObjectAcl，请求体用 SDK 的结构体：把 `GetObjectAcl` 返回的 `Owner`、`Grants` 交给 `PutObjectAcl`，SDK 重新序列化。工具拿不到原始 XML。实测会丢东西：元素顺序变了；SDK 不认识的元素和属性被丢掉；被授权者的类型如果写成子元素而不是 `xsi:type` 属性，SDK 解析不出来，PutObjectAcl 在本地校验就报错，请求发不出去。
- 上传之后调 PutObjectAcl，请求体用 GetObjectAcl 应答的原始字节，一个字节都不改。SDK 照常负责寻址、签名、重试、长度和校验值。
- 选第三种（用户 2026-12-24 定）。理由：存储给出的名单原样写回，工具不做转换，出错的地方最少。

**上传之后要不要读回来核对。**

- 不核对，上传和写入请求成功就算成功。请求最少。
- 只用一次 HEAD 核对八项内容信息和标签个数。发现不了标签内容和访问权限的问题。
- 全部核对：HEAD 备份对象比八项内容信息；源对象有标签时读备份对象的标签逐个比；读备份对象的访问权限逐条比。
- 先不做（用户 2026-12-24 定）。内部存储和本地 minio 上都出现过「请求成功、信息没有存上」的情况，所以不核对时，存储有没有把某项信息存上，工具不会发现。

**加密设置为什么不带。**

AWS 的服务端复制（PUT Object - Copy）也不带源对象的加密设置，副本用目标桶的默认加密。恢复到源桶时，对象会用源桶的默认加密。另外，用客户自己的密钥加密（SSE-C）的对象，现在备份时就读不下来（下载时要提供密钥），这次不改变这一点。

## 5. 备份一个对象的过程

以第 1 节例子里那个不分段的 `photos/2026/a.jpg` 为例，请求的顺序：

```
1. HEAD 源对象              取 ETag、大小、八项内容信息，看有没有 x-amz-tagging-count；ETag 和清单行不一样就记 mismatch.txt，到此为止
2. GetObjectTagging 源对象  只在第 1 步看到 x-amz-tagging-count 时做；读标签
3. GetObjectAcl 源对象      留下应答正文的原始字节
4. GET 源对象，PUT 备份对象  上传请求头带八项内容信息和标签，不带访问权限
5. 比较 ETag                用上传应答里的 ETag 和源对象的比；不一样记 backup_failed.txt（stage=etag），到此为止
6. PutObjectAcl 备份对象    请求体是第 3 步的原始字节
7. 记 backup_ok.txt
```

多段对象只有第 4 步不同：八项内容信息和标签写在创建分段上传的请求里，分段照旧上传，全部分段完成之后才做第 6 步。

请求次数：

| | 现在 | 这次（没有标签的对象） | 这次（有标签的对象） |
|---|---|---|---|
| 普通对象 | 3 | 5 | 6 |
| 多段对象 | 3，每个分段再加 2 次（下载和上传） | 5，每个分段再加 2 次 | 6，每个分段再加 2 次 |

多出来的请求都不传数据。

出错时都记进 `backup_failed.txt`，`backup_failed.log` 里的 `stage` 说明是哪一步：

| `stage` | 哪一步出错 | 备份桶里留下什么 |
|---|---|---|
| `head` | 第 1 步，HEAD 源对象出错（不变） | 没有对象 |
| `tags` | 第 2 步，读源对象的标签出错 | 没有对象 |
| `acl` | 第 3 步，读源对象的访问权限出错，或者应答正文是空的 | 没有对象 |
| `upload` | 第 4 步，上传出错（不变） | 可能有不完整的对象，和现在一样 |
| `etag` | 第 5 步，两边 ETag 不一样（不变） | 内容不对的副本，和现在一样 |
| `acl_write` | 第 6 步，往备份对象写访问权限出错 | 没有访问权限的备份对象（默认的 private） |

第 1、2、3 步都在上传之前：读不了的对象不上传，备份桶里不留只备份了一半的对象。

被杀在上传成功之后、访问权限写上之前：备份桶里有一个访问权限还是默认值的对象，结果文件里没有这一行。续跑和重试的规则不变（AGENTS.md 不变量 29、32）：这一行在行号记录之后，会被重新备份一遍，重新上传后再写访问权限。

## 6. 读回来核对（先不做）

这一步 2026-12-24 定先不做，2026-12-25 起实现（配置开关 `verify_backup_metadata`，默认开），做法见 `2026-12-25-backup-verify-design.md`；下面这一节是当时的约定，实现时照它做。

对不上的，这一行记 `backup_failed.txt`，`stage=verify`，`backup_failed.log` 里的错误说明哪一项不一样、两边的值各是什么。

- **八项内容信息**：HEAD 备份对象，和第 1 步从源对象读到的比。源对象上有哪一项，备份对象上就要有相同的值。源对象上没有的项不比，存储给备份对象补的默认值不算错。自定义元数据按「名字到值」整体比，两边必须完全相同。
- **标签**：源对象有标签时，读备份对象的标签，两边每一对「名字和值」都要有，不看顺序。源对象没有标签时不读。
- **访问权限**：读备份对象的访问权限，同样留下原始字节。两份原始字节相同就通过；不同则比较 SDK 解析出来的两份结构：Owner 的 ID、每一条授权（被授权者的类型、ID、URI、邮箱，权限），不看顺序。显示名不比，它由存储填充。SDK 不认识的元素不参与比较。

## 7. 依据

以下是 AWS 的行为、两个 SDK 的做法和内部存储的实测。

**AWS 文档**

- API 参考 HEAD Object 的「Response Elements」：HEAD 返回内容类型、缓存策略等八项，其中自定义元数据以 `x-amz-meta-` 开头；返回标签个数 `x-amz-tagging-count`，标签内容要调 GetObjectTagging；访问权限不在 HEAD 的返回里。
- API 参考 PUT Object 和 Create Multipart Upload 的「Request Syntax」：上传请求可以带 `x-amz-tagging`（值要按 URL 查询参数的写法编码）、`x-amz-acl`、四个 `x-amz-grant-*`，以及八项内容信息各自的请求头。
- API 参考 PUT Object acl：访问权限「可以用请求体设置，也可以用请求头设置」；请求体里的 Owner 元素不是必填的；写对象的访问权限要有 `WRITE_ACP` 权限。
- 用户指南「Working with object metadata」（`UsingMetadata.html`）：自定义元数据合计最多 2 KB；值里有非 ASCII 字符时，返回的是按 RFC 2047 编码后的样子。
- 用户指南「Tagging your objects」：一个对象最多 10 个标签，名字最长 128 个字符，值最长 256 个字符。
- API 参考 PUT Object - Copy 的 `x-amz-acl`、`x-amz-storage-class` 和加密设置三处：服务端复制不带访问权限（副本是 `private`），存储类型和加密设置用目标桶的默认值。

**aws-sdk-go-v2 v1.114.10**

- `deserializers.go` 的 `awsRestxml_deserializeOpHttpBindingsHeadObjectOutput`：把 `x-amz-meta-` 开头的响应头收进 `Metadata`，名字转成小写，值原样给出。
- `serializers.go` 的 `awsRestxml_serializeOpHttpBindingsPutObjectInput` 和 Create Multipart Upload 的同一段：`Tagging`、`ACL`、`GrantRead` 等字段各写成一个请求头。`Tagging` 的值原样放进 `x-amz-tagging`，SDK 不替调用方编码。
- `PutObjectAclInput` 的 `AccessControlPolicy` 字段：按 XML 写进请求体。2026-12-24 实测，SDK 还会给这个请求带上 `x-amz-checksum-crc32`。
- `deserializers.go` 的 `awsRestxml_deserializeDocumentGrantee`：被授权者的类型只从 `xsi:type` 属性读，不认识的元素跳过。
- smithy-go v1.28.9 的 `middleware/step_deserialize.go` 和 `transport/http/request.go`：应答在 `DeserializeOutput.RawResponse` 里；`SetStream` 换请求正文。

**minio-go v7.3.0**

- `api-put-object.go` 第 240–242 行：`PutObjectOptions.UserTags` 写成 `x-amz-tagging` 请求头，编码在 `pkg/tags/tags.go` 的 `tagSet.String()`：名字和值分别做 `url.QueryEscape`。
- `api-get-object-acl.go`：只有读对象访问权限的 `GetObjectACL`，没有写的函数。

**本地 minio（RELEASE.2025-09-06，2026-12-24 实测）**

- 标签：上传时带标签，单次上传和多段上传都生效。
- 访问权限：任何写法都不生效（请求成功，权限没变）。所以访问权限只能在内部存储和假 S3 上验证。

**内部存储（2026-12-24 实测）**：见第 10 节。

## 8. 和现在不一样的行为

- 每个对象多两到三次请求（第 5 节）。
- 没有标签的对象不读标签；带标签的对象读一次。
- 读不到源对象的标签或访问权限的对象，以前能备份字节，现在记进 `backup_failed.txt`（`stage=tags` 或 `stage=acl`），不备份字节（用户 2026-12-24 定）。
- 上传之后不读回核对：存储有没有把某项信息存上，工具不会发现（用户 2026-12-24 定，先不做）。
- `backup_failed.log` 里多了三个 `stage` 取值。

## 9. 使用上要知道的

- **只有备份账户自己是主人的对象能完整备份。** 内部存储拒绝把别的账户的编号写进访问权限（第 10 节，3b）。别的账户当主人的对象分三种情况：
  - 备份账户没有任何授权：HEAD 就是 403，记 `backup_failed.txt`（`stage=head`），和现在一样。
  - 只有读的授权：读得到字节，读不到访问权限，记 `backup_failed.txt`（`stage=acl`），不备份字节。
  - 有读和读访问权限的授权：读得到访问权限，但名单里有别的账户的编号，写不进去，记 `backup_failed.txt`（`stage=acl_write`）；字节已经上传，备份对象是默认的 private。
- **覆盖上传会把对象的访问权限重置成 private**（第 10 节）。所以每次备份，包括重试和续跑，都要重新调 PutObjectAcl；不能假设备份桶里已有的访问权限还在。
- **自定义元数据的值含非 ASCII 字符时**，内部存储读回来的值是双重编码的（第 10 节，4a）。工具原样写回后读回来是否相同，没有测（第 12 节）；现在不读回核对，写回后值变了也发现不了。
- 以后做恢复时，从备份对象上读回这些信息的做法和这里相同：HEAD 备份对象取八项内容信息，读它的标签和访问权限，写回源桶时按第 5 节的顺序反过来做一遍。
- 备份对象的内容和源对象完全一样，包括分帧残留。从备份对象恢复，得到的是损坏时的原样。
- 备份对象的归属、最后修改时间、版本号由存储在写入时决定，和源对象可能不同。

## 10. 内部存储上的测试结果（2026-12-24）

测试说明和脚本（`docs/2026-12-24-internal-storage-metadata-test.md` 和同目录的 `.sh`）已在 2026-12-24 删除；完整的结果当时记在说明的「附 3」，现在只剩下面这张表。内部存储上跑过的是说明的早期版本。

| 编号 | 测试 | 结果 |
|---|---|---|
| 1a | 单次上传，带八项内容信息和标签 | 十个请求头全部原样读回，含 `x-amz-website-redirect-location`；`Expires` 格式不变；`x-amz-tagging-count: 2`；标签正确 |
| 1b | 多段上传 | 和 1a 相同 |
| 1c | 读一个没有标签的对象的标签 | 返回 200 和空集合；HEAD 没有 `x-amz-tagging-count` |
| 2a–2d | 访问权限的四种写法 | 都生效（上传时带预设值、上传时带一条授权、上传后用请求头写预设值、上传后用请求头逐条写） |
| 2e | 用请求体原样写回读到的名单 | 生效；读回的正文和写入的逐字节相同 |
| 2f | 用请求体写一份写明的名单 | 生效 |
| 3a | 请求体里不写 Owner | 400 `MalformedACLError`（AWS 文档说 Owner 可以省略） |
| 3b | 源对象属于另一个账户 | 备份账户读不到它的数据、标签、访问权限（403）；把它的名单写给备份对象：400 `InvalidArgument`，`Invalid id` |
| 4a | 自定义元数据的值含中文 | 读回的是双重编码的值 |
| 4b | 名字含大写字母 | 读回小写；仅大小写不同的两个名字算一项，值用逗号合并；同一个请求里发两个这样的头会被签名校验挡住（403） |
| 4c | 标签带空格和符号 | 正确 |
| 4d | PutObjectAcl 带 `x-amz-checksum-crc32` | 请求被接受，访问权限生效；校验值不校验 |

另外两条：

- CompleteMultipartUpload 的 XML 里 ETag 带引号会被拒（400 `MalformedXML`）。工具上传分段后去掉了引号，不受影响。
- 应答的 XML 命名空间是 `http://obs.myclouds.com/doc/2015-06-30/`，不是 S3 的。2f 说明内部存储也接受 S3 命名空间的请求体；原样写回用的是它自己给出的那一份。

## 11. 我拍板的决定（可以否决）

用户定的：

1. **元数据写到备份对象上，以后从备份对象恢复。**
2. **八项内容信息、标签、访问权限都带；存储类型和对象锁不带。**
3. **标签在上传时带上；访问权限用 GetObjectAcl 读、上传之后用 PutObjectAcl 写。**
4. **访问权限的请求体用 GetObjectAcl 应答的原始字节，不做转换；上传请求里不带访问权限**（2026-12-24）。
5. **读不到源对象的访问权限：记 `backup_failed.txt`，不备份字节**（2026-12-24）。
6. **读不到源对象的标签：记 `backup_failed.txt`，不备份字节；只有 HEAD 里看到 `x-amz-tagging-count` 才去读标签**（2026-12-24）。
7. **上传之后不读回核对**（2026-12-24，先不做）。

我定的：

8. **读到的访问权限正文是空的：不发 PutObjectAcl，记 `backup_failed.txt`（`stage=acl`）。** 内部存储对没有请求头的空请求体返回 400。
9. **加密设置不带。**
10. **ETag 不一样时不再写访问权限。**
11. **汇总里的数字不变**，失败的步骤看 `backup_failed.log` 里的 `stage`。
12. **`stage` 新增三个取值**：`tags`、`acl`、`acl_write`。

## 12. 没有验证的地方

- 把内部存储自己返回的非 ASCII 自定义元数据值原样写回去，读回是否相同。没有测（现在这份测试说明的 4a 里有这一步）。现在不读回核对，写回后值变了工具也不会发现。
- 备份账户不是对象主人、但同时有读和读访问权限的授权的对象：内部存储上这一档没有测到（3b 里备份账户读不到任何东西）。
- 访问权限名单里只有别的账户的编号作为被授权者（Owner 是备份账户自己）时，PutObjectAcl 是否也被拒。
- 多段对象在 Complete 之后调 PutObjectAcl：早先的一份内部存储测试记录说有效，这次没有单列。
- 内部存储上还没跑现在这份说明里的 2c、2d（上传时一个请求头里用逗号写两个被授权者、写成两行）。早先的一份内部存储测试记录说这两种都生效。
- 本地 minio 不等于内部存储；AWS 自己的服务上没有实测，依据只有文档和 SDK 源码。

## 13. 留给实现者

接口的改动先记在这里（AGENTS.md 第 10 节）：

- `S3API.HeadObject` 现在只返回 ETag 和大小，改成同时返回八项内容信息和标签个数（`x-amz-tagging-count`）。`-check-file` 调用它的地方跟着改，行为不变。
- `S3API.PutObjectStream` 和 `S3API.CreateMultipart` 多一个参数：上传请求里带的内容信息和标签。
- `S3API` 新增三个方法：读源对象的标签、读源对象的访问权限（返回原始字节）、往备份对象写访问权限（原始字节）。读备份对象的方法等做核对时再加。
- `awsS3API` 和 `tracedAPI` 各加 `GetObjectTagging`、`GetObjectAcl`、`PutObjectAcl`，进度行的在途请求（AGENTS.md 不变量 28）要能点名它们。
- 原始字节的拿和写用两个 per-call 中间件：
  - 读：在 Deserialize 步骤用 `middleware.After` 加一个中间件，调 `next.HandleDeserialize` 之后从 `out.RawResponse.(*smithyhttp.Response)` 把正文读进内存，再换回去让 SDK 的解析器照常解析，字节留在闭包里。放在 `Before` 会在请求发出之前运行，什么都抓不到。
  - 写：在 Serialize 步骤用 `middleware.After` 加一个中间件，用 `SetStream` 把请求正文换成原始字节（包一层带 `Close` 的 `*bytes.Reader`），`Content-Type` 设成 `application/xml`；`AccessControlPolicy` 给一个非 nil 的占位值。SDK 之后的步骤照常算长度、校验值和签名。
  - 这依赖 SDK 内部的步骤顺序，SDK 升级时要重新验证。
- 不手工构造并签名请求。
- 测试里的替身 `FakeS3`、`scriptedS3`、`headRecorder` 跟着改。在 HTTP 层应答的几个假 S3 也要能应答读标签、读访问权限、写访问权限这三种请求。
- 新的请求出错时交给慢速模式的判断和现有的请求相同（不变量 10）：没有应答或 5xx 算节点失败，4xx 不算。
- 结构体的名字、函数怎么拆分、`stage` 的文字写进日志的具体格式，由实现者定。
- 标签请求头的编码：名字和值分别做 `url.QueryEscape`，用 `=` 连接，多对之间用 `&`，顺序照读到的顺序，不排序。

设计里写明的行为都要有测试：

- 单次上传的请求头里有八项内容信息；有标签时还有 `x-amz-tagging`，没有标签时没有这个请求头。创建分段上传的请求相同。上传请求里没有 `x-amz-acl` 和 `x-amz-grant-*`。
- HEAD 没有 `x-amz-tagging-count` 时不读标签；有的时候读。
- 标签的名字或值里有空格、`&`、`=`、`+`、中文时，上传请求头 `x-amz-tagging` 的值是它们的编码（名字和值分别做 `url.QueryEscape`），顺序照读到的顺序。
- PutObjectAcl 的请求体和 GetObjectAcl 应答的正文逐字节相同，带内部存储的命名空间。
- 出错分流：六个 `stage` 各一个，`backup_failed.log` 里写的是对应的 `stage`；读标签或读访问权限失败时备份桶里没有对象；访问权限正文是空的不发 PutObjectAcl；ETag 不一样时不写访问权限。
- 慢速模式：三种新请求在没有应答、5xx、4xx 时各自算什么。
- 进度行点名三种新请求。
- 多段对象：内容和标签在创建请求里，访问权限在分段全部完成之后写。
- 被杀在上传之后、访问权限写上之前，续跑时这一行重新备份，备份对象最后带着访问权限。
- `-check-file` 的结果和现在相同。
- 现有测试要改的范围：三个替身；`TestS3ClientReportsEveryKindOfRequestOpenToTheWorkersSlot` 加三个子测试；所有调用 `HeadObject` 的测试跟着改返回值。
- 真实端点：`TestBackupRelayRealS3` 和 `TestRowsFeedBackRealS3` 走的也是备份这条路，在本地 minio 上要照常通过：它们断言的是备份桶里对象的 ETag 和字节，没有断言请求头。

## 14. 工作量

工具代码估计新增 250 到 350 行（内容信息的结构、标签个数、原始字节的两个中间件、三种新请求、标签的编码），改动约 100 行（接口、调用处、在途请求的上报）。测试估计 400 行以上。这是读过代码后的估计，没有实际写过。

要改的文档是 `chunked_check_tool` 下的 `README.md`、`AGENTS.md` 和 `docs/ai-test-guide.md`（A2 备份那个用例加上：备份对象带着源对象的元数据）。
