# aws_chunked_uploader：指定上传内容的字节 — 设计

日期：2026-12-10

## 意图

`aws_chunked_uploader` 现在给每个对象的内容是固定的 `byte(i*7)`（`upload.go` 的 `content()`），走遍 0–255 全部字节值。造测试数据时想指定内容由哪些字节组成，比如只用 `a b 1 2 ?`，或者带上 `0xff`。

## 目标

- 配置里加一个数组，指定内容的字节组成。
- 数组每一项是一个字节：写成字符本身（`a`、`?`），或写成十六进制（`0xff`）。
- 不写这个配置时，内容和现在完全一样。

## 非目标

- 不做每个对象内容不同、不做随机。
- 数组里一项不代表一串字节（`"\r\n"`、`0d0a` 都不接受）。
- 不支持 UTF-8 多字节字符。

## 约束

- 配置项是字符串数组。YAML 里不加引号时，数字（`1`、`0xff`）原样按文本读进来，所以不用加引号；`?` 不加引号会被读成空的键，读配置时报错，所以要写成 `"?"`（或 `0x3f`）。
- 配置模板 `config.yaml` 要跟着改（`TestTheShippedConfigTemplateLoads` 会原样读入它）。

## 方案

考虑过三种写法：

1. **字符串数组，每项一个字节**（选定）。`content_bytes: ["a", "b", "1", "2", "?", "0xff"]`。最贴近用户的要求，规则也最简单。
2. **一个字符串**，`content: "ab12?"`。十六进制值没法和字符区分开，放弃。
3. **一个十六进制串**，`content_hex: "61 62 31 32 3f ff"`。可读性差，放弃。

实现要点：

- `Config` 加 `ContentBytes []string`，YAML 名 `content_bytes`。
- 解析每一项：
  - 以 `0x`（或 `0X`）开头：后面必须正好两位十六进制数字，取这个字节。
  - 否则：必须正好是一个字节的字符（ASCII），取这个字节。
  - 其他情况报错，报错里带上这一项原文：超过一个字节、`0x` 后面不是两位十六进制、UTF-8 多字节字符。
- `content(size, bytes)`：第 i 个字节是 `bytes[i % len(bytes)]`。`object_size` 比数组短时自然截断。
- 不写或写空数组时，用现在的 `byte(i*7)`。
- `run` 里所有对象仍然共用同一份内容。
- `configLines` 多打一行 `content_bytes: ...`，不写时打「all byte values」之类的说明。

## 改动范围

- `aws_chunked_uploader/config.go`：字段、解析、检查、`configLines`。
- `aws_chunked_uploader/upload.go`：`content()` 带上字节数组。
- `aws_chunked_uploader/config.yaml`：加带注释的示例（加引号的写法）。
- `aws_chunked_uploader/README.md`、`AGENTS.md` §5：配置字段说明。
- 测试：读到数组后内容正确；数组里的项多于一个字节、十六进制不对时报错；不写时内容不变；模板能原样读入。

## 留给实现者

- 模板里是把 `content_bytes` 直接写上，还是只留注释：我的决定是直接写上示例，注释里说明删掉就回到全部字节值。
- 报错文案和日志措辞。
