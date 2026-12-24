# 内部存储测试说明：对象的元数据、标签和访问权限（2026-12-24）

## 为什么要测

备份工具 `chunked_check_tool` 把一个对象从源桶复制到备份桶时，除了字节，还要把对象的元数据带到备份对象上：内容类型这些内容信息、标签、访问权限。它读写这些信息用的是 AWS S3 的标准接口。

需要确认内部存储对这些请求的处理和 AWS S3 是否一致，尤其是访问权限：写入的请求返回成功之后，权限是不是真的变了。

本地的 minio 上，写访问权限的几种写法都没有生效（请求成功，权限没变），所以这件事只能在内部存储上确认。

## 要回答的问题

1. 上传时带上的八项内容信息和标签，之后能不能原样读回来。
2. 访问权限有几种写法，哪几种写完之后真的生效。其中五种是把访问权限放在请求头（header）里：上传时带（2a、2b），或上传之后用请求头写（2c、2d、2g）。另外两种是把名单放在请求体里（2e、2f）。
3. 往一个对象写另一个对象的访问权限名单时，名单里的对象主人会不会带来问题。
4. 几个边界情况：没有标签的对象、含中文的自定义元数据、带空格和符号的标签、带校验值请求头的请求。

## 怎样运行，结果是什么格式

用同目录下的脚本 `2026-12-24-internal-storage-metadata-test.sh`，一条命令跑完全部测试。它把结果写成一份 20 行左右的报告：

```sh
cd chunked_check_tool/docs
AK=<访问密钥> SK=<私有密钥> sh 2026-12-24-internal-storage-metadata-test.sh http://地址:端口 meta-src meta-dst > result.txt
```

- 有第二个账户时，在命令前面再加 `BAK=<第二个账户的访问密钥> BSK=<它的私有密钥>`，3b 才会运行。
- 地址是 `https` 并且证书是自签名的，在命令前面加 `INSECURE=1`。
- 两个桶不存在时脚本会创建它们。测试会在两个桶里留下二十来个很小的对象：`p0`、`t1`、`t2`、`t3`、`a1` 到 `a8`、`e1`、`e1b`、`e2`、`e3`，有第二个账户时还有 `b1`。脚本不删除任何东西。

把 `result.txt` 的全部内容带回来就可以，它不含密钥。后面各节的命令是每个测试的具体内容，想单独重做一个测试时可以用。

报告的格式是固定的：

```
# internal storage metadata test result (format 1)
env: date=… endpoint=… curl=… src=… dst=… second_account=yes 或 no
bucket: <桶名> create-or-exists=<状态码>
account: A id length=<数字>
<每个测试一行>
summary: <每个测试的结果>
```

每个测试占一行，字段之间用 ` | ` 分开，以 `result=` 结尾。

| 字段 | 含义 |
|---|---|
| `PUT 200`、`PUT ?acl 501 (NotImplemented)` | 请求的状态码。请求失败时，括号里是存储返回的错误码 |
| `HEAD same=9/9 missing=[…] changed=[…]` | 九个内容信息请求头里，读回来和写入时相同的有几个；缺的是哪几个；值变了的有哪些，括号里是读回来的值 |
| `x-amz-tagging-count=2` | HEAD 返回的标签个数，`none` 表示没有返回这个请求头 |
| `GET ?tagging 200 tags=[env=prod; owner=team-a]` | 读回的标签，值已经解码 |
| `owner=A grants=[A:FULL_CONTROL ALLUSERS:READ] anon=403` | 读回的访问权限名单，以及不带凭证去读对象的状态码。`A`、`B` 是两个账户，`ALLUSERS` 是所有人，`AUTHENTICATEDUSERS` 是已登录的用户，`ID_EMPTY` 表示存储没有给出被授权者的编号，`id:xxxxxxxx…` 是别的账户 |
| `result=` | 这个测试的结果，取值见下表 |

`result` 的取值：

| 取值 | 含义 |
|---|---|
| `SAME_AS_AWS` | 读回来的和 AWS 相同 |
| `DIFF` | 读回来了，但和 AWS 不同 |
| `EFFECTIVE` | 访问权限写上了，并且生效 |
| `NOT_EFFECTIVE` | 写入的请求成功了，权限却没有变 |
| `ERROR` | 有请求失败 |
| `STABLE`、`CHANGED` | 只用于 4a：把读回来的值再写一次，读回来的相同或不同 |
| `READABLE`、`NOT_READABLE` | 只用于 3b：账户 A 能不能读账户 B 上传的对象的访问权限 |
| `INFO` | 这一行只记录看到的情况，没有期望的结果 |
| `SKIPPED` | 没有运行，例如没有给第二个账户时的 3b |

2g 没有来自 AWS 文档的期望结果。它的 `result` 只说明内部存储实际做到了什么：`EFFECTIVE` 是三条授权都写上了，并且不带凭证能读到；`NOT_EFFECTIVE` 是请求成功了，但名单和请求要写的不一样，或者不带凭证读不到；`ERROR` 是请求被拒绝。

本地 minio 上的报告节选：

```
1a upload with the 8 content headers and tags (single PUT) | PUT 200 | HEAD same=8/9 missing=[x-amz-website-redirect-location] changed=[] x-amz-tagging-count=2 GET ?tagging 200 tags=[env=prod; owner=team-a] | result=DIFF
2a ACL by header on the upload (x-amz-acl: public-read) | PUT 200 | GET ?acl 200 owner=- grants=[ID_EMPTY:FULL_CONTROL] anon=403 | result=NOT_EFFECTIVE
summary: 1a=DIFF 2a=NOT_EFFECTIVE …
```

脚本运行不了、需要手工做时，按上面的格式每个测试写一行，至少写清请求的状态码、读回来的内容和 `result`。

## 准备

- 两个可以随便写的测试桶，下文写作 `meta-src` 和 `meta-dst`。
- 一个账户的访问密钥，下文写作账户 A。能准备第二个账户 B 的话一起准备，第 3 组的 3b 要用。
- 需要 curl 7.75 或更新的版本。用别的客户端发同样的请求也可以，注意 `x-amz-` 开头的请求头都要参与签名。
- 后面各节的命令用到下面四行和两个函数，把值换成实际的。地址是 `https` 并且证书是自签名的，在 `S` 和 `anon` 两个函数里各加一个 `-k`。

```sh
E="http://地址:端口"
AK="账户A的AK"
SK="账户A的SK"
SRC="meta-src"
DST="meta-dst"

# 带签名的请求，后面的参数和 curl 相同
S() { curl -s --aws-sigv4 "aws:amz:us-east-1:s3" --user "$AK:$SK" "$@"; }
# 不带凭证去读一个对象，只打印状态码
anon() { curl -s -o /dev/null -w '%{http_code}\n' "$@"; }

# 账户 A 在访问权限名单里的编号，2b、2d、2g 要用
S -o /dev/null -X PUT "$E/$DST/p0" --data-binary "hello world"
ID=$(S "$E/$DST/p0?acl" | tr -d '\n' | sed -E 's#.*<[Ii][Dd]>([^<]*)</[Ii][Dd]>.*#\1#')
```

手工做这些测试时，每个测试要记下三样东西：

- 请求的状态码，出错时还有应答的正文。
- 之后读回来的内容。
- 第 2 组、第 3 组里，不带凭证去读对象的状态码。200 表示「所有人可读」生效了，403 表示没有生效。

手工测试留下的对象，测完之后可以删除。

## 第 1 组：内容信息和标签

### 1a 单次上传

上传时带十个请求头：八项内容信息（其中自定义元数据有两项）和标签。然后 HEAD 读回，再读标签。

```sh
S -o /dev/null -w 'PUT %{http_code}\n' -X PUT "$E/$SRC/t1" \
  -H "Content-Type: image/jpeg" \
  -H "Cache-Control: max-age=3600" \
  -H 'Content-Disposition: attachment; filename="a.jpg"' \
  -H "Content-Encoding: x-test" \
  -H "Content-Language: zh-CN" \
  -H "Expires: Wed, 21 Oct 2026 07:28:00 GMT" \
  -H "x-amz-meta-batch: 20261220" \
  -H "x-amz-meta-note: hello world" \
  -H "x-amz-website-redirect-location: /index.html" \
  -H "x-amz-tagging: env=prod&owner=team-a" \
  --data-binary "hello world"

S -I "$E/$SRC/t1"                # HEAD
S "$E/$SRC/t1?tagging"; echo     # 读标签
```

AWS 上的结果：

- 上传返回 200。
- HEAD 返回同样的十个请求头，另外返回 `x-amz-tagging-count: 2`。
- 读标签返回两对：`env=prod`、`owner=team-a`。

请记录 HEAD 返回的请求头里缺了哪一项、哪一项的值和写入时不同，尤其是 `Expires` 的格式。

### 1b 多段上传

同样的十个请求头放在创建分段上传的请求上，上传一个分段，然后完成。

```sh
UP=$(S -X POST "$E/$SRC/t2?uploads" \
    -H "Content-Type: image/jpeg" -H "Cache-Control: max-age=3600" \
    -H 'Content-Disposition: attachment; filename="a.jpg"' -H "Content-Encoding: x-test" \
    -H "Content-Language: zh-CN" -H "Expires: Wed, 21 Oct 2026 07:28:00 GMT" \
    -H "x-amz-meta-batch: 20261220" -H "x-amz-meta-note: hello world" \
    -H "x-amz-website-redirect-location: /index.html" -H "x-amz-tagging: env=prod&owner=team-a" \
  | tr -d '\n' | sed -E 's/.*<[Uu]pload[Ii]d>([^<]*)<\/[Uu]pload[Ii]d>.*/\1/')
ET=$(S -o /dev/null -D - -X PUT "$E/$SRC/t2?partNumber=1&uploadId=$UP" --data-binary "hello world" \
  | sed -nE 's/^[Ee][Tt][Aa][Gg]: "?([^"\r]*)"?.*/\1/p' | tr -d '\r')
S -X POST "$E/$SRC/t2?uploadId=$UP" -H "Content-Type: application/xml" \
  --data-binary "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"$ET\"</ETag></Part></CompleteMultipartUpload>"; echo

S -I "$E/$SRC/t2"
S "$E/$SRC/t2?tagging"; echo
```

期望的结果和 1a 相同。

### 1c 没有标签的对象

```sh
S -o /dev/null -w 'PUT %{http_code}\n' -X PUT "$E/$SRC/t3" --data-binary "hello world"
S -w '\nHTTP %{http_code}\n' "$E/$SRC/t3?tagging"
S -I "$E/$SRC/t3"
```

AWS 上的结果：读标签返回 200，标签集合是空的；HEAD 里没有 `x-amz-tagging-count`。

请记录读标签返回的状态码和正文。备份工具对每个对象都会读一次标签，这里如果返回错误，绝大多数对象都备份不了。

## 第 2 组：访问权限

访问权限（ACL）是一张名单，写明哪个账户或哪类用户能对这个对象做什么。下面前六个测试的目的相同：让「所有人」都能读这个对象，只是写法不同。备份工具打算用的是 2e。2g 是另一种写法：把同一个授权请求头重复写成多行，AWS 文档没有说明这种写法。

每个测试之后都有两行检查：读回这个对象的访问权限，以及不带凭证去读它。

AWS 上的结果：前六种写法之后都一样，名单里有两条授权（对象主人拥有全部权限，所有人可以读），不带凭证读取返回 200。

### 2a 上传时用请求头（header）带预设的访问权限

```sh
S -o /dev/null -w 'PUT %{http_code}\n' -X PUT "$E/$SRC/a1" -H "x-amz-acl: public-read" --data-binary "hello world"
S "$E/$SRC/a1?acl"; echo
anon "$E/$SRC/a1"
```

### 2b 上传时用请求头（header）带逐条写出的授权

两条授权各写一个请求头：对象主人拥有全部权限，所有人可以读。

```sh
S -o /dev/null -w 'PUT %{http_code}\n' -X PUT "$E/$SRC/a2" \
  -H "x-amz-grant-full-control: id=\"$ID\"" \
  -H 'x-amz-grant-read: uri="http://acs.amazonaws.com/groups/global/AllUsers"' --data-binary "hello world"
S "$E/$SRC/a2?acl"; echo
anon "$E/$SRC/a2"
```

### 2c 上传之后，用请求头（header）写预设的访问权限

```sh
S -o /dev/null -w 'PUT %{http_code}\n' -X PUT "$E/$SRC/a3" --data-binary "hello world"
S -o /dev/null -w 'PUT ?acl %{http_code}\n' -X PUT "$E/$SRC/a3?acl" -H "x-amz-acl: public-read"
S "$E/$SRC/a3?acl"; echo
anon "$E/$SRC/a3"
```

### 2d 上传之后，用请求头（header）逐条写授权

```sh
S -o /dev/null -w 'PUT %{http_code}\n' -X PUT "$E/$SRC/a4" --data-binary "hello world"
S -o /dev/null -w 'PUT ?acl %{http_code}\n' -X PUT "$E/$SRC/a4?acl" \
  -H "x-amz-grant-full-control: id=\"$ID\"" \
  -H 'x-amz-grant-read: uri="http://acs.amazonaws.com/groups/global/AllUsers"'
S "$E/$SRC/a4?acl"; echo
anon "$E/$SRC/a4"
```

这个请求里的两条授权和 2b 相同，只是写在上传之后的那次请求里。

### 2e 上传之后，用请求体写：读一个对象的名单，原样写给另一个对象

这是备份工具的写法：先上传备份对象，再读源对象的访问权限，把读到的 XML 原样作为请求体写给备份对象。

```sh
S -o /dev/null -w 'PUT %{http_code}\n' -X PUT "$E/$DST/a5" --data-binary "hello world"
S "$E/$SRC/a1?acl" > acl.xml          # 读 2a 那个对象的名单
cat acl.xml; echo
S -o /dev/null -w 'PUT ?acl %{http_code}\n' -X PUT "$E/$DST/a5?acl" \
  -H "Content-Type: application/xml" --data-binary @acl.xml
S "$E/$DST/a5?acl"; echo
anon "$E/$DST/a5"
```

请记录两份名单是否相同。如果 2a 在内部存储上没有生效，`acl.xml` 里只有默认的一条授权，这时请接着做 2f。

### 2f 上传之后，用请求体写一份写明了「所有人可读」的名单

```sh
S -o /dev/null -w 'PUT %{http_code}\n' -X PUT "$E/$DST/a6" --data-binary "hello world"
ID=$(S "$E/$DST/a6?acl" | tr -d '\n' | sed -E 's#.*<[Ii][Dd]>([^<]*)</[Ii][Dd]>.*#\1#')
cat > acl-all.xml <<EOF
<AccessControlPolicy xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Owner><ID>$ID</ID></Owner><AccessControlList><Grant><Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="CanonicalUser"><ID>$ID</ID></Grantee><Permission>FULL_CONTROL</Permission></Grant><Grant><Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="Group"><URI>http://acs.amazonaws.com/groups/global/AllUsers</URI></Grantee><Permission>READ</Permission></Grant></AccessControlList></AccessControlPolicy>
EOF
S -o /dev/null -w 'PUT ?acl %{http_code}\n' -X PUT "$E/$DST/a6?acl" \
  -H "Content-Type: application/xml" --data-binary @acl-all.xml
S "$E/$DST/a6?acl"; echo
anon "$E/$DST/a6"
```

`ID` 是上传 `a6` 的账户在访问权限名单里的编号，取自 `GET ?acl` 返回的 `Owner`。

### 2g 上传之后，同一个授权请求头重复写成多行

2d 把多个被授权者放在一个请求头里。这里的写法是把 `x-amz-grant-read` 写成两行，每行一个被授权者。AWS 文档给出的写法是 2d 那一种，没有说明重复写成多行时会怎样。

这个请求要写的是三条授权：对象主人拥有全部权限，对象主人可以读，所有人可以读。

```sh
S -o /dev/null -w 'PUT %{http_code}\n' -X PUT "$E/$SRC/a8" --data-binary "hello world"
S -o /dev/null -w 'PUT ?acl %{http_code}\n' -X PUT "$E/$SRC/a8?acl" \
  -H "x-amz-grant-full-control: id=\"$ID\"" \
  -H "x-amz-grant-read: id=\"$ID\"" \
  -H 'x-amz-grant-read: uri="http://acs.amazonaws.com/groups/global/AllUsers"'
S "$E/$SRC/a8?acl"; echo
anon "$E/$SRC/a8"
```

请记录请求的状态码、读回的名单里有哪几条授权、不带凭证读取的状态码。

## 第 3 组：名单里的对象主人

备份对象是备份工具上传的，它的主人是备份用的账户。源对象的主人可能是别的账户（桶里有多个 owner 上传的对象）。这一组看名单里的「对象主人」会不会带来问题。

### 3a 请求体里不写对象主人

```sh
S -o /dev/null -w 'PUT %{http_code}\n' -X PUT "$E/$DST/a7" --data-binary "hello world"
sed -E 's#<Owner>.*</Owner>##' acl-all.xml > acl-noowner.xml
S -o /dev/null -w 'PUT ?acl %{http_code}\n' -X PUT "$E/$DST/a7?acl" \
  -H "Content-Type: application/xml" --data-binary @acl-noowner.xml
S "$E/$DST/a7?acl"; echo
anon "$E/$DST/a7"
```

AWS 文档里，请求体中的 `Owner` 不是必填的。

### 3b 源对象属于另一个账户

需要账户 B。

1. 用账户 B 在 `meta-src` 里上传一个对象 `b1`。
2. 用账户 A 读它的访问权限和标签：`S "$E/$SRC/b1?acl"`、`S "$E/$SRC/b1?tagging"`。请记录两个请求的状态码和正文。
3. 用账户 A 在 `meta-dst` 里上传 `b1`，把第 2 步读到的名单作为请求体写给它（写法同 2e）。
4. 请记录：写入请求的状态码；之后 `S "$E/$DST/b1?acl"` 返回的对象主人和授权；这个备份对象现在归哪个账户。

备份工具用账户 A 的密钥备份桶里所有对象，包括账户 B 上传的。第 2 步如果读不了，这些对象在工具里会备份失败。

## 第 4 组：边界情况

### 4a 自定义元数据的值含中文

```sh
S -o /dev/null -w 'PUT %{http_code}\n' -X PUT "$E/$SRC/e1" -H "x-amz-meta-note: 备份批次2026" --data-binary "hello world"
S -I "$E/$SRC/e1" | grep -i '^x-amz-meta'
V=$(S -I "$E/$SRC/e1" | tr -d '\r' | awk 'tolower($0) ~ /^x-amz-meta-note:/ {sub(/^[^:]*: */, ""); print; exit}')
S -o /dev/null -w 'PUT %{http_code}\n' -X PUT "$E/$SRC/e1b" -H "x-amz-meta-note: $V" --data-binary "hello world"
S -I "$E/$SRC/e1b" | grep -i '^x-amz-meta'
```

AWS 返回的是编码后的值，形如 `=?UTF-8?B?…?=`。备份工具读到什么就原样写回备份对象，所以后面两条命令把读回来的值再写一次：请记录两次读回来的值是不是相同，以及它们长什么样。

### 4b 自定义元数据的名字含大写字母

```sh
S -o /dev/null -w 'PUT %{http_code}\n' -X PUT "$E/$SRC/e2" -H "x-amz-meta-BatchId: 1" --data-binary "hello world"
S -I "$E/$SRC/e2" | grep -i '^x-amz-meta'
```

AWS 把名字存成小写，返回 `x-amz-meta-batchid`。请记录内部存储返回的请求头名字，以及大小写不同的两个名字算不算两项。

### 4c 标签的名字和值带空格、加号、等号、斜杠

```sh
S -o /dev/null -w 'PUT %{http_code}\n' -X PUT "$E/$SRC/e3" \
  -H "x-amz-tagging: name=team%20a&plus=a%2Bb&eq=x%3Dy&path=a%2Fb" --data-binary "hello world"
S "$E/$SRC/e3?tagging"; echo
```

AWS 返回解码后的值：`name=team a`、`plus=a+b`、`eq=x=y`、`path=a/b`。

### 4d 写访问权限的请求带校验值请求头

备份工具用的 SDK 发这个请求时，会带一个 CRC32 校验值请求头。下面的命令对 2f 的名单做同样的事。

```sh
CRC=$(python3 -c 'import zlib,base64;print(base64.b64encode(zlib.crc32(open("acl-all.xml","rb").read()).to_bytes(4,"big")).decode())')
S -o /dev/null -w 'PUT ?acl %{http_code}\n' -X PUT "$E/$DST/a6?acl" \
  -H "Content-Type: application/xml" -H "x-amz-checksum-crc32: $CRC" --data-binary @acl-all.xml
S "$E/$DST/a6?acl"; echo
```

请记录请求是被接受、被拒绝，还是被忽略。

## 附 1：备份工具实际发出的请求

工具用的是 aws-sdk-go-v2 v1.114.10。下面是 2026-12-24 在进程内的桩服务器上记下的请求，去掉了签名、日期和长度这些每个请求都有的请求头。

上传一个备份对象（单次上传）：

```
PUT /备份桶/对象名
content-type: image/jpeg
x-amz-meta-batch: 20261220
x-amz-tagging: env=prod
x-amz-content-sha256: UNSIGNED-PAYLOAD

（正文是对象的原始字节）
```

多段对象把内容信息和标签放在创建分段上传的请求上（`POST /备份桶/对象名?uploads`），请求头相同。

写访问权限：

```
PUT /备份桶/对象名?acl
content-type: application/xml
x-amz-checksum-crc32: wzI60A==

（正文是读到的名单的 XML，和 2e 相同）
```

## 附 2：本地 minio 上的结果

作为参照，脚本和上面的命令都在本地 minio（RELEASE.2025-09-06）上运行过，机器是 macOS。脚本的 3b 只用同一个账户充当第二个账户跑过，没有在 Linux 上跑过。结果是：

- 1a、1b：十个请求头里，HEAD 返回了九个，没有返回 `x-amz-website-redirect-location`；标签个数和标签内容都正确。
- 1c：返回 200，标签集合是空的。
- 第 2 组：七种写法都没有生效。2c 返回 501，2d 和 2g 返回 400，其余返回成功，但读回的名单都只有默认的一条，不带凭证读取都是 403。
- 3a：请求返回成功，名单没有变化。
- 4a：返回编码后的值，再写一次后读回来的值相同。4b：返回小写的名字。4c：返回解码后的值。4d：请求被接受。

## 依据

AWS 的行为来自 AWS 文档：

- API 参考 HEAD Object 的「Response Elements」。
- API 参考 PUT Object、Create Multipart Upload 的「Request Syntax」。
- API 参考 PUT Object acl：访问权限可以用请求体设置，也可以用请求头设置；请求体中的 `Owner` 不是必填的。
- 用户指南「Access control list (ACL) overview」的「Canned ACL」一节：`public-read` 是对象主人拥有全部权限，所有人可以读。
- 用户指南「Working with object metadata」的「User-defined metadata」一节：名字存成小写；含非 ASCII 字符的值返回时是编码后的。
- 用户指南「Tagging your objects」。
