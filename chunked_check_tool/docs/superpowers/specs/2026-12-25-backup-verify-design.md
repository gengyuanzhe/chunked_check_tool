# 备份后读回核对的设计（2026-12-25）

## 1. 要做的事

`2026-12-24-backup-object-metadata-design.md` 第 6 节当时定「先不做」，现在做：备份一个对象的最后一步（写完访问权限之后、记 `backup_ok.txt` 之前），把备份对象的元数据读回来，和上传时带过去的值比。对不上的行记 `backup_failed.txt`（`stage=verify`），日志写明哪一项不一样、两边的值各是什么。

用户 2026-12-25 定：加配置开关 `verify_backup_metadata`，默认开；「直接做」，不再逐项确认。

## 2. 核对什么、怎么比

- **八项内容信息**：HEAD 备份对象。七项（内容类型、缓存策略、下载时的文件名、内容编码、语言、缓存过期时间、网页跳转地址）上传时的值非空才比，备份对象上必须有相同的值；上传时为空的项不比，存储给备份对象补的默认值不算错。内容编码和上传时的值比，也就是去掉了 `aws-chunked` 这个词之后的值。自定义元数据按「名字到值」整张表比，两边必须完全相同。
- **标签**：源对象的 HEAD 报告了标签个数才读备份对象的标签。按「名字到值」比，不看顺序，两边必须完全相同。源对象没有标签时不读。
- **访问权限**：读备份对象的访问权限，留下应答正文的原始字节和 SDK 解析出来的结构。两份原始字节相同就通过；不同则比较两份结构：Owner 的 ID、每一条授权（被授权者的类型、ID、URI、邮箱，权限），不看顺序。显示名不比，它由存储填充。SDK 不认识的元素不参与比较。任何一边没有解析出来的结构时，按对不上处理。

## 3. 请求

每个 worker 多一个绑在备份桶上的客户端（同一个节点，在途请求上报给同一个 worker），发三次读：

1. HEAD 备份对象。
2. `GET ?tagging`，只在源对象的 HEAD 报告了标签个数时。
3. `GET ?acl`。

每个对象因此多三次请求。开关关掉时这三次都不发，行为和现在一样。

## 4. 对不上、读失败

- **对不上**：记 `backup_failed.txt` 和 `backup_failed.log`（`stage=verify`，错误说明哪一项、两边的值），汇总的 `backup_failed` 加一。备份对象留在备份桶里。节点判定是「应答过」，不算节点故障。
- **读请求失败**：同样记 `stage=verify`。没有应答或应答是 5xx 算节点故障（进慢速模式），4xx 不算，和其他请求一样。
- **访问权限的应答正文是空的**：按对不上处理，算「应答过」。

## 5. 不做的事

- 不新增汇总数字。失败的原因看 `backup_failed.log` 里的 `stage=verify`。
- 不核对字节和对象名。字节由 ETag 终验管，对象名上传时原样使用。
- 不核对存储类型、对象锁、加密设置，备份不带这三样。
- 不改 `-check-file`。

## 6. 要改的地方

- `config.go`：`verify_backup_metadata`（布尔，默认开），配置快照里打印。
- `main.go`：备份的 worker 多建一个绑在备份桶的客户端，传给 `NewBackupChecker`。
- `s3client.go`：`GetObjectACL` 多返回一份 SDK 解析后的访问权限。
- `backup.go`：流程末尾的核对和 `stage=verify`。
- 测试替身 `FakeS3` 和四个 HTTP 层假 S3：能应答备份桶上的这三种读。
- 文档：`README.md`、`AGENTS.md`（不变量 33 和配置表）、`2026-12-24` 设计文档第 6 节、测试指南。

## 7. 没验证的

- 私有存储上非 ASCII 自定义元数据原样写回再读回是否相同（`2026-12-24` 设计第 12 节）。
- 访问权限：`2026-12-24` 设计第 10 节 2e 测的正是工具的写法（读一个对象的名单、原样写给同一账户的另一个对象），生效，读回的正文和写入的逐字节相同。备份对象是新对象，字节不同时走的结构比较在私有存储上没有跑过；多段对象在 Complete 之后写访问权限，早先的记录说有效，这次没有单列。
- 本地 minio 的 HEAD 不返回网页跳转地址，写访问权限不生效。真实端点测试只用 minio 能原样存下的元数据。

## 8. 依据

读回核对读的是存储对刚写好的对象给出的应答。三个来源对「读到什么」的说法：

- **AWS 文档**：API 参考 GetObjectAcl 的「Response Syntax」：应答是 `AccessControlPolicy`，里面是 `Owner`（`ID`、`DisplayName`）和 `AccessControlList`（每条 `Grant` 是 `Grantee` 加 `Permission`；被授权者的类型写在 `Grantee` 的 `xsi:type` 属性里）。HeadObject 的「Response Elements」：八项内容信息各有一个响应头，自定义元数据以 `x-amz-meta-` 开头，标签个数是 `x-amz-tagging-count`，标签内容要调 GetObjectTagging。
- **aws-sdk-go-v2 v1.114.10**：`api_op_GetObjectAcl.go` 的 `GetObjectAclOutput` 把应答摊平成 `Owner` 和 `Grants []types.Grant`（`Grantee` 的 `Type`、`ID`、`URI`、`EmailAddress`、`DisplayName`，以及 `Permission`）；`deserializers.go` 的 `awsRestxml_deserializeOpDocumentGetObjectAclOutput`（第 7487 行起）只认 `Owner` 和 `AccessControlList` 两个元素，其余的跳过。工具用它的解析结果做结构比较，用中间件留下的原始字节做字节比较。
- **minio-go v7.3.0**：`api-get-object-acl.go` 的 `GetObjectACL` 返回 `*ObjectInfo`，里面是 `Owner` 和 `Grant []Grant`；它不留原始字节，没有可对照的写法。

私有存储自己怎么应答（值是否逐字节相同）没有测过，见第 7 节。
