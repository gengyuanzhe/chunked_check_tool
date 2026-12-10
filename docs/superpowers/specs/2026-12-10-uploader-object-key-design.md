# aws_chunked_uploader：对象名不带目录 — 设计

日期：2026-12-10

## 意图

`aws_chunked_uploader` 现在给对象起名 `{prefix}{SDK}/{类型}/{序号}`，例如 `aws-chunked/aws/unsigned-trailer/000000`，类型是名字里的一层目录。用户希望类型作为名字的前缀部分，不要目录层级，格式类似 `{prefix}unsigned_trailer_00001`。

## 目标

- 对象名是 `{prefix}{SDK}_{类型}_{序号}`，例如 `aws-chunked/aws_unsigned-trailer_000000`。

## 非目标

- 不改配置里的 `ways` 写法（还是 `minio/signed`），不改汇报行里的写法。
- 不改 `prefix` 的含义：它还是以 `/` 结尾的目录前缀。

## 约束

- SDK 留在名字里（用户 2026-12-10 选定）。四种组合里 `aws/unsigned-trailer` 和 `minio/unsigned-trailer` 是同一个类型、不同 SDK；名字里不留 SDK 的话这两种会重名，后传的覆盖先传的。
- 类型名保持现在的写法（`unsigned-trailer` 带连字符），字段之间用下划线连接。
- 序号保持 6 位、从 0 开始。

## 方案

考虑过两种写法：

1. **`{prefix}{SDK}_{类型}_{序号}`**（选定）。四种组合的名字各不相同。
2. **`{prefix}{类型}_{序号}`**。完全按用户举的例子，但 `aws/unsigned-trailer` 和 `minio/unsigned-trailer` 重名，同一个序号上后传的覆盖先传的，四种组合只剩三种对象。用户没有选这种。

实现要点：

- `objectKey` 从 `fmt.Sprintf("%s%s/%s/%06d", prefix, w.sdk, w.kind.name, idx)` 改成 `fmt.Sprintf("%s%s_%s_%06d", prefix, w.sdk, w.kind.name, idx)`，注释同步改。
- 其余代码不动：`run`、两个 uploader、配置都只通过 `objectKey` 拿名字。

## 改动范围

- `aws_chunked_uploader/upload.go`：`objectKey` 和它的注释。
- `aws_chunked_uploader/upload_test.go`：三处写死了旧名字的断言（`TestObjectKeyNamesTheSdkTheWayAndTheObject` 的两条、`TestRunUploadsOnlyTheNamedWaysInTheOrderNamed` 的四条、`TestRunReportsAFailedUploadAndGoesOn` 的一条）。
- `aws_chunked_uploader/README.md`：对象名规则那一行、输出示例里的两行。

## 留给实现者

- 注释和文档措辞。
