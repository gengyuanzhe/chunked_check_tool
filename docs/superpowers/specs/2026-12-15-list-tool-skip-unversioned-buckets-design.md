# delete_marker_list_tool 跳过从来没有开启过多版本的桶 设计文档（2026-12-15）

## 1. 要解决的事

从来没有开启过多版本的桶里不会有删除标记，扫描它是白费时间。这次让工具在扫描每个桶之前先查询它的多版本状态，这样的桶直接跳过。每个桶的查询结果都写进 `run.log`。

## 2. 依据

三个来源的说法一致。

- **AWS 官方文档**：
  - 《Amazon S3 API Reference》的 `GetBucketVersioning` 页面：请求是 `GET /?versioning`；返回的 `Status` 只有 `Enabled` 和 `Suspended` 两个取值；从来没有开启过多版本的桶，返回的 `<VersioningConfiguration>` 里没有 `<Status>`；查询者必须是桶的拥有者。
  - 《Amazon S3 User Guide》的「Working with delete markers」一节：在开启或暂停多版本的桶里，不带版本号删除对象都会产生删除标记。
- **AWS SDK（aws-sdk-go-v2 v1.114.10）**：`api_op_GetBucketVersioning.go` 的 `GetBucketVersioning`，返回值里的 `Status` 是 `types.BucketVersioningStatus`；`types/enums.go` 只定义了 `Enabled` 和 `Suspended`。应答里没有 `Status` 时，它是空字符串。
- **minio SDK（minio-go v7.4.1）**：`api-bucket-versioning.go` 的 `GetBucketVersioning`，同样发带 `versioning` 参数的 GET 请求，状态常量也只有 `Enabled` 和 `Suspended`。

私有存储在这个接口上的行为，用户 2026-12-15 告知和 AWS 一致，所以这次不先探测。

## 3. 做法

### 3.1 什么时候查询

工具检查完一个桶能访问之后、开始扫描之前，对它发一次查询多版本状态的请求。检查没通过的桶不再多发这次请求。

### 3.2 怎么判断

- **`Enabled`（开启）**：扫描。
- **`Suspended`（暂停）**：扫描。开启期间留下的删除标记还在，暂停期间不带版本号删除对象也会产生删除标记。
- **空（从来没有开启过）**：跳过。
- **查不到**：扫描，并在日志里写明原因。查不到包括查询出错、没有权限、返回了不认识的状态，以及存储回 200 但正文不是一个多版本配置（正文为空、是别的元素，或者 `Status` 没有内容）。
- **查询超时**：这个桶不扫描，记为没扫成并写明超时，接着处理下一个桶（用户 2026-12-15 定）。存储收下了连接却没有及时应答时，去列举只会再等同一个存储。等多久算超时由 `response_header_timeout` 决定，默认不限。

拿不准的时候一律扫描：多扫一个桶只是费时间，漏扫一个桶会丢掉它的删除标记。

### 3.3 日志

整批目录下的 `run.log` 里，每个查过的桶有一行查询结果：

```
2026/12/15 10:30:01 bucket=ab start
2026/12/15 10:30:01 bucket=ab versioning=Enabled
2026/12/15 10:30:02 bucket=cd start
2026/12/15 10:30:02 bucket=cd versioning=never_enabled
2026/12/15 10:30:03 bucket=ef start
2026/12/15 10:30:03 bucket=ef versioning=unknown err=operation error S3: GetBucketVersioning, https response error StatusCode: 403
```

状态有四种写法：`Enabled`、`Suspended`、`never_enabled`、`unknown`。`unknown` 表示没有查到，后面跟着原因。每个桶只占一行，被跳过的桶也是（用户 2026-12-15 定）。这一行在查到之后马上写入，不等这个桶扫完：一个桶可能要扫几个小时，运行中途被打断时，查过的结果也要留在日志里。桶自己的 `run.log` 里也写一行 `versioning=<状态>`。

### 3.4 被跳过的桶

- 不生成 `delete_markers.txt`，不写 `scan_status.txt`，也不打印这个桶的汇总。
- 整批的汇总里记为 `bucket=<桶名> no_versioning`，算作已完成，退出码不受影响。

### 3.5 补扫

被跳过的桶没有 `scan_status.txt`，所以用 `-resume-dir` 补扫时，它会被再检查一次、再查询一次多版本状态，然后再次被跳过，查询结果也会再写一遍。这个过程不发起任何列举请求。

### 3.6 权限

工具从此对存储发三种请求：检查桶能不能访问、查询多版本状态、列举版本。密钥需要有查询多版本状态的权限。没有权限时工具不会停下，只是照常扫描这个桶，并在日志里记下原因。

### 3.7 查询超时的桶

查询多版本状态超时的桶不扫描：

- 不生成 `delete_markers.txt`，不写 `scan_status.txt`。
- 整批的 `run.log` 里先有一行 `bucket=<桶名> versioning=unknown err=<超时的原因>`，再有一行 `bucket=<桶名> not_scanned err=<同样的原因>`。
- 整批的汇总里记为 `bucket=<桶名> not_scanned`，算作没完成，退出码是 1。
- 之后用 `-resume-dir` 补扫时，这个桶被重新查询。

## 4. 这次不做的事

- 不保存查询结果，每次运行都重新查询。
- 不改 `delete_markers.txt`、`list_failed.txt` 等文件的格式。
- 不改 `delete_marker_cleanup_tool`。

## 5. 我拍板的决定（可以否决）

1. **查不到多版本状态时照常扫描。** 接口报错、没有权限、返回了不认识的内容，都按「有删除标记」处理。查询超时除外：这种桶报错并跳过（用户 2026-12-15 定）。
2. **被跳过的桶不写 `scan_status.txt`。** 这样补扫时会重新查询，桶的状态如果变了（后来开启了多版本），下一次补扫就能发现。代价是每次补扫对这类桶多发两个请求。
3. **查询放在检查桶之后。** 桶不能用时，不必再多发一次请求。
