# aws_chunked_uploader

往一个 S3 存储上传普通的对象，每个对象一次传完。PUT 请求的请求体用三种编码方式各上传一遍，另外再用 POST 上传一遍。对象内容相同，区别只在请求怎么发。

本仓库针对的私有存储有一个 BUG：它把上传请求体里的分帧格式、尾部校验和、分块签名当作对象内容原样存下来（见上一级目录的 `AGENTS.md` 第 5 节）。这个工具用来给这样的存储造测试数据，每个上传的签名都由真实的客户端库完成。

## 上传哪几种

| 对象名里的方式 | 请求头 `x-amz-content-sha256` | aws-sdk-go-v2 | minio-go |
|---|---|---|---|
| `unsigned-trailer` | `STREAMING-UNSIGNED-PAYLOAD-TRAILER` | 上传 | 上传 |
| `signed` | `STREAMING-AWS4-HMAC-SHA256-PAYLOAD` | 不支持 | 上传 |
| `signed-trailer` | `STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER` | 不支持 | 上传 |
| `post` | 没有（请求是 POST，请求体是表单） | 签名，由工具发送 | 签名，由工具发送 |

所以一共六种组合。PUT 的三种编码方式里，AWS SDK for Go 只会发第一种：它没有给数据块签名的代码。

POST 上传不是请求体的编码方式，它是另一种请求。请求发到桶的地址，整个请求体是一个表单（`multipart/form-data`）。对象内容是表单的最后一个字段 `file`。它前面的字段是对象名 `key`、签名相关的字段和策略 `policy`；minio-go 还会放进桶名 `bucket`，带 tag 时两种组合都有 `tagging`。策略是一份 JSON，列出这次上传必须满足的条件。

两个 SDK 都只给 POST 上传签名，也就是给出桶的地址和表单里的字段，它们不发这个请求。表单由工具拼好并发出去，只发一次，不重试。两种 POST 组合的差别有四处：字段名的大小写（`X-Amz-Algorithm` 和 `x-amz-algorithm`，两种写法 AWS 文档都允许）、minio-go 的表单里多一个 `bucket` 字段、策略的排版、策略到期时间的写法。

一个 200000 字节的对象，请求体分别是：

- `unsigned-trailer`：每个数据块以 `<字节数的十六进制>\r\n` 开头，最后是 `0\r\n` 和 `x-amz-checksum-sha256:<值>`。
- `signed`：每个数据块以 `<字节数>;chunk-signature=<签名>\r\n` 开头。
- `signed-trailer`：和 `signed` 一样，最后再多一段校验和与它的签名。

## 用法

```bash
# 当前平台
go build -o aws_chunked_uploader .
./aws_chunked_uploader -c config.yaml -bkt <桶名>

# Linux amd64（交叉编译，目标机不需要 Go）
GOOS=linux GOARCH=amd64 go build -o aws_chunked_uploader_amd64 .

# Linux arm64
GOOS=linux GOARCH=arm64 go build -o aws_chunked_uploader_arm64 .
```

交叉编译出的二进制可以直接复制到 Linux 服务器上运行（例如用 `scp`），目标机不需要安装 Go 或其他运行时依赖（静态编译）。运行时的参数和上面一样。

桶要事先建好。目录里带了一份带注释的配置模板 `config.yaml`，把它复制一份、填上地址和密钥就能用。

### config.yaml

```yaml
endpoints:
  - 10.0.0.1:8080
  - 10.0.0.2:8080
scheme: http          # 存储实际用 http 还是 https 访问；https 时不校验证书
ak: <访问密钥>
sk: <私有密钥>
prefix: aws-chunked/  # 对象名的前缀
object_size: 200000   # 每个对象的内容有多少字节
count: 2              # 每种组合上传几个对象
ways:                 # 上传哪几种组合，按写的顺序
  - minio/signed
  - aws/unsigned-trailer
content_bytes:        # 对象内容由哪些字节组成，可以不写
  - a
  - b
  - "?"
  - 0xff
tagging:              # POST 上传带的 tag，可以不写
  owner: cct
  purpose: post-test
```

`endpoints`、`ak`、`sk` 必填。其余不写时是：`scheme: http`、`prefix: aws-chunked/`、`object_size: 204800`、`count: 1`。`prefix` 不以 `/` 结尾时会补上。

`ways` 可以写这六种，写别的启动时会报错并列出这六种：

- `aws/unsigned-trailer`
- `minio/unsigned-trailer`
- `minio/signed`
- `minio/signed-trailer`
- `aws/post`
- `minio/post`

不写 `ways` 时六种都传。`count` 和 `object_size` 对 `ways` 里的每种组合都一样。

`content_bytes` 指定对象内容由哪些字节组成，按数组顺序循环填满 `object_size`。每一项是一个字节，两种写法：

- 字符本身：`a`、`b`、`?`。
- `0x` 加两位十六进制：`0xff`、`0x0d`。

数字和十六进制不加引号也能读对。`?` 必须加引号，否则 YAML 会把它读成空的键，启动时报错。0x80 及以上的字节只能写十六进制，因为 YAML 字符串是 UTF-8，写不出单个高字节。一项多于一个字节（`ab`、`0d0a`）时启动报错。不写 `content_bytes` 时，内容是 0–255 全部字节值循环。

`tagging` 写 POST 上传带的 tag，每一项是一个 tag 的名字和值。写了之后，所有 POST 上传都带这组 tag；不写就不带。PUT 的组合不带 tag。tag 在请求里按名字排序，所以同样的配置每次生成的请求相同。

对象名是 `<prefix><SDK>_<方式>_<序号>`，各段之间用下划线连接，不分目录。例如 `aws-chunked/minio_signed_000001`，序号从 0 开始，不足 6 位时前面补 0。SDK 留在名字里，所以同一个序号上六种组合的名字互不相同，没有一次上传会覆盖另一次：

- `aws-chunked/aws_unsigned-trailer_000001`
- `aws-chunked/minio_unsigned-trailer_000001`
- `aws-chunked/minio_signed_000001`
- `aws-chunked/minio_signed-trailer_000001`
- `aws-chunked/aws_post_000001`
- `aws-chunked/minio_post_000001`

## 输出

每个上传一行，写到标准输出，带时间：

```
2026/12/10 14:55:14 ok aws-chunked/aws_unsigned-trailer_000000 etag=0dc70e7e16bbf09a7fd2ced0d7b72376
2026/12/10 14:55:14 ok aws-chunked/minio_post_000000 etag=0dc70e7e16bbf09a7fd2ced0d7b72376
2026/12/10 14:55:14 FAIL aws-chunked/minio_signed_000000: <存储返回的错误>
```

最后是 `ways` 里每种组合一行汇总和一行总数：

```
summary: minio/signed uploaded=2 failed=0
summary: 8 uploaded, 0 failed
```

- 上传失败，或者请求发出去时的编码方式不是这一种组合应有的那一种，都记为失败。所以即使存储把请求收下了，方式不对也会报出来。对 POST 上传，核对的是发出去的请求是 POST，并且请求体是表单。
- POST 上传的结果行有没有 `etag=`，取决于存储的应答里有没有 ETag。minio 的应答里有，上面示例里的那一行就是它输出的样子。AWS 文档写的默认应答是一个空的应答，里面没有 ETag，这时结果行是 `ok aws-chunked/minio_post_000000`，后面没有 `etag=`。
- 没有失败时退出码是 0，有失败时是 1；配置或参数有问题时是 2。
- 上传失败不重试，存储不应答、拒绝请求时当场报出来，接着上传下一个。
- AWS SDK 报错时会写「https response error」，即使存储是用 http 访问的。这是 SDK 的措辞，原因见 `AGENTS.md`。

## 限制

- minio-go 只接受 3 到 63 个字符的桶名。桶名更短时，minio-go 的四种组合都会失败，AWS SDK 的两种不受影响。
- minio-go 会检查 tag。tag 的名字或值里有字母、数字、空格和 `+ - = . _ : / @` 之外的字符，名字超过 128 个字符，值超过 256 个字符，或者 tag 多于 10 个时，`minio/post` 不发请求，直接报错，报错里写明是 `tagging` 配置的 tag 不符合这些规则。AWS SDK 不做这个检查，`aws/post` 照常上传，由存储决定接不接受。
- 上传是一个接一个做的，没有并发。
- POST 上传（带 tag 和不带 tag）只在本地 minio 上验证过，在私有存储上没有跑过。
- 在会解掉这些编码的存储上（例如 minio），存下来的是对象内容本身，六种组合的 ETag 相同。只有在把请求体原样保存的存储上，PUT 的对象里才会留下编码。

## 测试

```bash
go test -race ./...
```

`TestEveryWayGoesOutInTheShapeOfItsKind` 对着测试里的记录服务器检查六种组合在 http 和 https 下的请求。

`TestUploadsAreAcceptedByARealStorage` 和 `TestTagsOfAPostUploadAreStored` 需要一个会校验签名、策略和校验和的存储，不设环境变量时跳过。前者把六种组合各上传一次，再把每个对象读回来；后者用两种 POST 组合各上传一个带 tag 的对象，再把 tag 读回来核对：

```bash
go test -exec "env S3_ENDPOINT=127.0.0.1:9110 S3_AK=minioadmin S3_SK=minioadmin123" \
  . -run 'TestUploadsAreAcceptedByARealStorage|TestTagsOfAPostUploadAreStored' -v
```

桶名默认 `uploader-test`，可以用 `S3_BUCKET` 换。
