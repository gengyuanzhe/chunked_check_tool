#!/bin/sh
# Runs the tests described in 2026-12-24-internal-storage-metadata-test.md
# against one S3 endpoint and prints a compact report on standard output.
#
# Usage, from the directory that holds this script (docs/ of chunked_check_tool):
#   AK=<access key> SK=<secret key> sh 2026-12-24-internal-storage-metadata-test.sh <endpoint> <source bucket> <destination bucket> > result.txt
#   Add BAK=<second account's access key> BSK=<its secret key> to run test 3b too.
#   Add INSECURE=1 for an https endpoint with a self-signed certificate.
#
# Send the whole result file back. The report has one line per test and
# contains no keys. The two buckets are created when they do not exist. The
# objects the tests write are left in the buckets; nothing is deleted. Needs
# curl 7.75 or newer; the shell parts use only POSIX tools.
#
# The result of a test is one of:
#   SAME_AS_AWS   read back the same as on AWS
#   DIFF          read back, but different from AWS
#   EFFECTIVE     the access permissions were written and take effect
#   NOT_EFFECTIVE the request succeeded, but the permissions did not change
#   ERROR         a request failed
#   STABLE, CHANGED  test 4a: writing the read-back value again gives the same value, or a different one
#   READABLE, NOT_READABLE  test 3b: whether the first account can read the second account's object
#   INFO          the line states what was found; there is no expected result
#   SKIPPED       not run (3b without a second account)

E="$1"; SRC="$2"; DST="$3"
if [ -z "$E" ] || [ -z "$SRC" ] || [ -z "$DST" ] || [ -z "$AK" ] || [ -z "$SK" ]; then
  echo "usage: AK=<access key> SK=<secret key> sh $0 <endpoint> <source bucket> <destination bucket>" >&2
  exit 2
fi
if ! curl --help all 2>/dev/null | grep -q -- '--aws-sigv4'; then
  echo "curl 7.75 or newer is needed (--aws-sigv4)" >&2
  exit 2
fi

UAK="$AK"; USK="$SK"; B_ID=""
BODY="hello world"
TMP=$(mktemp -d) || exit 2
trap 'rm -rf "$TMP"' EXIT
SUMMARY=""

# ---- requests ----
# req: a signed request with the current account's keys. It prints the body,
# then the status code on the last line.
req() { curl -s ${INSECURE:+-k} --connect-timeout 10 --max-time 60 --aws-sigv4 "aws:amz:us-east-1:s3" --user "$UAK:$USK" -w '\n%{http_code}' "$@"; }
# anon: a read without credentials; prints the status code
anon() { curl -s ${INSECURE:+-k} --connect-timeout 10 --max-time 60 -o /dev/null -w '%{http_code}' "$@"; }
code() { printf '%s\n' "$1" | tail -n 1; }
# rbody <response>: the body of what req printed
rbody() { printf '%s\n' "$1" | sed '$d'; }
# text <text> [characters]: on one line, cut to the given length
text() { printf '%s' "$1" | tr '\n\r\t' '   ' | tr -s ' ' | awk -v n="${2:-120}" '{print substr($0, 1, n)}'; }
# st <response>: the status code, and the error code when the request failed
st() { e=$(rbody "$1" | text - 400 | sed -nE 's#.*<Code>([^<]*)</Code>.*#\1#p'); printf '%s%s' "$(code "$1")" "${e:+ ($e)}"; }
# hdr <headers> <header name in lower case>: the value of that header
hdr() { printf '%s\n' "$1" | awk -v n="$2" 'index(tolower($0), n ":") == 1 {sub(/^[^:]*: */, ""); print; exit}'; }
# headh <bucket> <key>: the headers of a HEAD request
headh() { r=$(req -I "$E/$1/$2"); printf '%s\n' "$r" | sed '$d' | tr -d '\r'; }
# put <bucket> <key> [curl options]: uploads BODY and prints the response
put() { b="$1"; k="$2"; shift 2; req -X PUT "$E/$b/$k" "$@" --data-binary "$BODY"; }

# ---- reading what came back ----
# acl_owner <xml>: the owner's ID as the storage writes it
acl_owner() { printf '%s' "$1" | tr -d '\r' | tr '>' '\n' | awk '{ sub(/^[ \t]+/, ""); sub(/[ \t]+$/, "") } $0 == "" { next } /^<AccessControlList/ { exit } f { sub(/<\/.*/, ""); print; exit } $0 == "<ID" { f = 1 }'; }
# norm <id>: A for the first account, B for the second, a prefix of the ID for anyone else, "-" when it is empty
norm() { if [ -z "$1" ]; then echo "-"; elif [ "$1" = "$A_ID" ]; then echo A; elif [ -n "$B_ID" ] && [ "$1" = "$B_ID" ]; then echo B; else printf 'id:%s…\n' "$(printf '%s' "$1" | awk '{print substr($0, 1, 8)}')"; fi; }
# grants <xml>: each grant as who:permission, sorted. A and B are the two
# accounts; ALLUSERS and AUTHENTICATEDUSERS are the groups Amazon S3 defines.
# The XML may come on one line or with line breaks and indentation; every
# ">" starts a new line, so an opening tag and its value end up on separate lines.
grants() { printf '%s' "$1" | tr -d '\r' | tr '>' '\n' | awk -v a="$A_ID" -v b="$B_ID" '
  function who() {
    if (type == "CanonicalUser") { if (id == a && a != "") return "A"; if (id == b && b != "") return "B"; if (id == "") return "ID_EMPTY"; return "id:" substr(id, 1, 8) "…" }
    if (type == "Group") { sub(/^.*\//, "", uri); return toupper(uri) }
    return type ":" id }
  { sub(/^[ \t]+/, ""); sub(/[ \t]+$/, "") }
  $0 == "" { next }
  $0 == "<Grant" { type=""; id=""; uri=""; perm=""; w=""; next }
  /xsi:type="/ { match($0, /xsi:type="[^"]*"/); type = substr($0, RSTART + 10, RLENGTH - 11); next }
  $0 == "<Type" { w="type"; next } $0 == "<ID" { w="id"; next } $0 == "<URI" { w="uri"; next } $0 == "<Permission" { w="perm"; next }
  $0 == "</Grant" { if (type != "" || id != "" || uri != "") print who() ":" perm; w=""; next }
  w != "" { v=$0; sub(/<\/.*/, "", v); if (w == "type") type=v; else if (w == "id") id=v; else if (w == "uri") uri=v; else perm=v; w="" }' | LC_ALL=C sort | tr '\n' ' ' | sed 's/ $//'; }
# tags <xml>: each tag as key=value, one per line, sorted
tags() { printf '%s' "$1" | tr -d '\r' | tr '>' '\n' | awk '
  { sub(/^[ \t]+/, ""); sub(/[ \t]+$/, "") }
  $0 == "" { next }
  $0 == "<Key" { w="k"; next } $0 == "<Value" { w="v"; next }
  w != "" { v=$0; sub(/<\/.*/, "", v); if (w == "k") k=v; else print k "=" v; w="" }' | LC_ALL=C sort; }
# inline <lines>: the lines joined with "; "
inline() { printf '%s\n' "$1" | awk '{ printf "%s%s", (NR > 1 ? "; " : ""), $0 }'; }

# acl_check <bucket> <key>: reads the access permissions and tries a read
# without credentials. Sets ACLTEXT.
acl_check() {
  ab=$(req "$E/$1/$2?acl")
  ACLTEXT="GET ?acl $(st "$ab") owner=$(norm "$(acl_owner "$(rbody "$ab")")") grants=[$(grants "$(rbody "$ab")")] anon=$(anon "$E/$1/$2")"
}
# acl_result <status code of the request that wrote the permissions> [<the grants the request asked for>]
# The second argument defaults to the two grants of tests 2a to 2f and 3a.
acl_result() {
  GR=$(printf '%s' "$ACLTEXT" | sed -nE 's/.*grants=\[([^]]*)\].*/\1/p')
  if [ "$1" = 200 ] && [ "$GR" = "${2:-A:FULL_CONTROL ALLUSERS:READ}" ] && printf '%s' "$ACLTEXT" | grep -q 'anon=200$'; then echo EFFECTIVE
  elif [ "$1" = 200 ]; then echo NOT_EFFECTIVE
  else echo ERROR; fi
}
# out <line> <test> <result>: prints the line of one test and remembers its result
out() { printf '%s | result=%s\n' "$1" "$3"; SUMMARY="$SUMMARY $2=$3"; }

# h10 <function>: calls the function with the ten headers of test 1 as its arguments
h10() {
  "$1" -H "Content-Type: image/jpeg" -H "Cache-Control: max-age=3600" -H 'Content-Disposition: attachment; filename="a.jpg"' \
    -H "Content-Encoding: x-test" -H "Content-Language: zh-CN" -H "Expires: Wed, 21 Oct 2026 07:28:00 GMT" \
    -H "x-amz-meta-batch: 20261220" -H "x-amz-meta-note: hello world" -H "x-amz-website-redirect-location: /index.html" \
    -H "x-amz-tagging: env=prod&owner=team-a"
}
# content_check <bucket> <key>: HEAD and read the tags. Sets CONTENTTEXT and CONTENTRESULT.
content_check() {
  h=$(headh "$1" "$2"); tb=$(req "$E/$1/$2?tagging")
  SAME=0; MISSING=""; CHANGED=""
  while IFS='|' read -r n v; do
    got=$(hdr "$h" "$(printf '%s' "$n" | tr 'A-Z' 'a-z')")
    if [ -z "$got" ]; then MISSING="$MISSING $n"
    elif [ "$got" = "$v" ]; then SAME=$((SAME + 1))
    else CHANGED="$CHANGED $n(read: $(text "$got" 40))"; fi
  done <<EOF
Content-Type|image/jpeg
Cache-Control|max-age=3600
Content-Disposition|attachment; filename="a.jpg"
Content-Encoding|x-test
Content-Language|zh-CN
Expires|Wed, 21 Oct 2026 07:28:00 GMT
x-amz-meta-batch|20261220
x-amz-meta-note|hello world
x-amz-website-redirect-location|/index.html
EOF
  tc=$(hdr "$h" x-amz-tagging-count); tgc=$(st "$tb"); tg=$(inline "$(tags "$(rbody "$tb")")")
  CONTENTTEXT="HEAD same=$SAME/9 missing=[${MISSING# }] changed=[${CHANGED# }] x-amz-tagging-count=${tc:-none} GET ?tagging $tgc tags=[$tg]"
  CONTENTRESULT=DIFF
  [ "$SAME" = 9 ] && [ -z "$MISSING" ] && [ -z "$CHANGED" ] && [ "$tc" = 2 ] && [ "$tgc" = 200 ] && [ "$tg" = "env=prod; owner=team-a" ] && CONTENTRESULT=SAME_AS_AWS
}

echo "# internal storage metadata test result (format 1)"
echo "env: date=$(date -u +%Y-%m-%dT%H:%M:%SZ) endpoint=$E curl=$(curl --version | sed -n 1p | awk '{print $2}') src=$SRC dst=$DST second_account=$([ -n "$BAK" ] && [ -n "$BSK" ] && echo yes || echo no)"
for b in "$SRC" "$DST"; do
  echo "bucket: $b create-or-exists=$(st "$(req -X PUT "$E/$b")")"
done

# The first account's ID, as the storage writes it in an access-permission list.
put "$DST" p0 >/dev/null
A_ID=$(acl_owner "$(rbody "$(req "$E/$DST/p0?acl")")")
echo "account: A id length=${#A_ID} (0 means the storage returns no owner ID)"

# ---- 1a, 1b
put10() { put "$SRC" t1 "$@"; }
r=$(h10 put10); content_check "$SRC" t1
out "1a upload with the 8 content headers and tags (single PUT) | PUT $(st "$r") | $CONTENTTEXT" 1a "$CONTENTRESULT"

create10() { req -X POST "$E/$SRC/t2?uploads" "$@"; }
r=$(h10 create10)
if [ "$(code "$r")" != 200 ]; then
  out "1b upload with the 8 content headers and tags (multipart) | create=$(st "$r") $(text "$(rbody "$r")" 160)" 1b ERROR
else
  UP=$(rbody "$r" | tr -d '\n' | sed -E 's/.*<[Uu]pload[Ii]d>([^<]*)<\/[Uu]pload[Ii]d>.*/\1/')
  req -D "$TMP/part" -o /dev/null -X PUT "$E/$SRC/t2?partNumber=1&uploadId=$UP" --data-binary "$BODY" >/dev/null
  ET=$(sed -nE 's/^[Ee][Tt][Aa][Gg]: "?([^"\r]*)"?.*/\1/p' "$TMP/part" | tr -d '\r')
  r=$(req -X POST "$E/$SRC/t2?uploadId=$UP" -H "Content-Type: application/xml" --data-binary "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"$ET\"</ETag></Part></CompleteMultipartUpload>")
  if [ "$(code "$r")" != 200 ]; then
    out "1b upload with the 8 content headers and tags (multipart) | complete=$(st "$r") $(text "$(rbody "$r")" 160)" 1b ERROR
  else
    content_check "$SRC" t2
    out "1b upload with the 8 content headers and tags (multipart; the headers go on the create request) | complete=$(st "$r") | $CONTENTTEXT" 1b "$CONTENTRESULT"
  fi
fi

# ---- 1c
r=$(put "$SRC" t3); tb=$(req "$E/$SRC/t3?tagging")
tg=$(inline "$(tags "$(rbody "$tb")")"); tc=$(hdr "$(headh "$SRC" t3)" x-amz-tagging-count)
res=DIFF; [ "$(st "$tb")" = 200 ] && [ -z "$tg" ] && [ -z "$tc" ] && res=SAME_AS_AWS
out "1c read the tags of an object without tags | PUT $(st "$r") | GET ?tagging $(st "$tb") tags=[$tg] x-amz-tagging-count=${tc:-none}" 1c "$res"

# ---- 2
ALL='x-amz-grant-read: uri="http://acs.amazonaws.com/groups/global/AllUsers"'
XML="Content-Type: application/xml"

r=$(put "$SRC" a1 -H "x-amz-acl: public-read"); acl_check "$SRC" a1
out "2a ACL by header on the upload (x-amz-acl: public-read) | PUT $(st "$r") | $ACLTEXT" 2a "$(acl_result "$(code "$r")")"

r=$(put "$SRC" a2 -H "x-amz-grant-full-control: id=\"$A_ID\"" -H "$ALL"); acl_check "$SRC" a2
out "2b ACL by header on the upload (x-amz-grant-full-control for the owner, x-amz-grant-read for all users) | PUT $(st "$r") | $ACLTEXT" 2b "$(acl_result "$(code "$r")")"

put "$SRC" a3 >/dev/null; r=$(req -X PUT "$E/$SRC/a3?acl" -H "x-amz-acl: public-read"); acl_check "$SRC" a3
out "2c ACL by header after the upload (PUT ?acl with x-amz-acl: public-read) | PUT ?acl $(st "$r") | $ACLTEXT" 2c "$(acl_result "$(code "$r")")"

put "$SRC" a4 >/dev/null; r=$(req -X PUT "$E/$SRC/a4?acl" -H "x-amz-grant-full-control: id=\"$A_ID\"" -H "$ALL"); acl_check "$SRC" a4
out "2d ACL by header after the upload (PUT ?acl with x-amz-grant-full-control for the owner and x-amz-grant-read for all users) | PUT ?acl $(st "$r") | $ACLTEXT" 2d "$(acl_result "$(code "$r")")"

put "$DST" a5 >/dev/null
rbody "$(req "$E/$SRC/a1?acl")" > "$TMP/acl.xml"
r=$(req -X PUT "$E/$DST/a5?acl" -H "$XML" --data-binary @"$TMP/acl.xml"); acl_check "$DST" a5
out "2e ACL in the body after the upload (the list read from another object, as the backup tool does) | source grants=[$(grants "$(cat "$TMP/acl.xml")")] PUT ?acl $(st "$r") | $ACLTEXT" 2e "$(acl_result "$(code "$r")")"

printf '%s' "<AccessControlPolicy xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Owner><ID>$A_ID</ID></Owner><AccessControlList><Grant><Grantee xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" xsi:type=\"CanonicalUser\"><ID>$A_ID</ID></Grantee><Permission>FULL_CONTROL</Permission></Grant><Grant><Grantee xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" xsi:type=\"Group\"><URI>http://acs.amazonaws.com/groups/global/AllUsers</URI></Grantee><Permission>READ</Permission></Grant></AccessControlList></AccessControlPolicy>" > "$TMP/acl-all.xml"
put "$DST" a6 >/dev/null
r=$(req -X PUT "$E/$DST/a6?acl" -H "$XML" --data-binary @"$TMP/acl-all.xml"); acl_check "$DST" a6
out "2f ACL in the body after the upload (a written-out list: the owner has full control, all users may read) | PUT ?acl $(st "$r") | $ACLTEXT" 2f "$(acl_result "$(code "$r")")"

# 2g: the same grant header on more than one line. The documentation of
# Amazon S3 shows several grantees in one header, separated by commas (2d),
# and says nothing about a repeated header. The request asks for three grants:
# the owner's full control, and read for the owner and for all users.
put "$SRC" a8 >/dev/null
r=$(req -X PUT "$E/$SRC/a8?acl" -H "x-amz-grant-full-control: id=\"$A_ID\"" -H "x-amz-grant-read: id=\"$A_ID\"" -H "$ALL"); acl_check "$SRC" a8
out "2g ACL by header after the upload, with x-amz-grant-read on two lines | PUT ?acl $(st "$r") | $ACLTEXT" 2g "$(acl_result "$(code "$r")" "A:FULL_CONTROL A:READ ALLUSERS:READ")"

# ---- 3
sed 's#<Owner>.*</Owner>##' "$TMP/acl-all.xml" > "$TMP/acl-noowner.xml"
put "$DST" a7 >/dev/null
r=$(req -X PUT "$E/$DST/a7?acl" -H "$XML" --data-binary @"$TMP/acl-noowner.xml"); acl_check "$DST" a7
out "3a ACL in the body after the upload, without the Owner element | PUT ?acl $(st "$r") | $ACLTEXT" 3a "$(acl_result "$(code "$r")")"

if [ -n "$BAK" ] && [ -n "$BSK" ]; then
  UAK="$BAK"; USK="$BSK"
  rb=$(put "$SRC" b1)
  B_ID=$(acl_owner "$(rbody "$(req "$E/$SRC/b1?acl")")")
  UAK="$AK"; USK="$SK"
  ra=$(req "$E/$SRC/b1?acl"); rt=$(req "$E/$SRC/b1?tagging")
  rbody "$ra" > "$TMP/b1.xml"
  put "$DST" b1 >/dev/null
  r=$(req -X PUT "$E/$DST/b1?acl" -H "$XML" --data-binary @"$TMP/b1.xml"); acl_check "$DST" b1
  res=NOT_READABLE; [ "$(code "$ra")" = 200 ] && res=READABLE
  out "3b an object uploaded by a second account | B uploads it: PUT $(st "$rb") | A reads it: GET ?acl $(st "$ra") grants=[$(grants "$(rbody "$ra")")] GET ?tagging $(st "$rt") | A writes that list to its own copy of the object: PUT ?acl $(st "$r") | $ACLTEXT" 3b "$res"
else
  out "3b an object uploaded by a second account | not run: no second account was given" 3b SKIPPED
fi

# ---- 4
put "$SRC" e1 -H "x-amz-meta-note: 备份批次2026" >/dev/null
v1=$(hdr "$(headh "$SRC" e1)" x-amz-meta-note)
put "$SRC" e1b -H "x-amz-meta-note: $v1" >/dev/null
v2=$(hdr "$(headh "$SRC" e1b)" x-amz-meta-note)
res=CHANGED; [ -n "$v1" ] && [ "$v1" = "$v2" ] && res=STABLE
out "4a custom metadata with Chinese characters | read back: $(text "$v1" 60) | that value written again and read back: $(text "$v2" 60)" 4a "$res"

put "$SRC" e2 -H "x-amz-meta-BatchId: 1" >/dev/null
names=$(headh "$SRC" e2 | awk 'tolower($0) ~ /^x-amz-meta-/ {sub(/:.*/, ""); printf "%s ", $0}')
out "4b a custom metadata name with upper-case letters (sent as x-amz-meta-BatchId) | the names HEAD returns: [${names% }]" 4b INFO

put "$SRC" e3 -H "x-amz-tagging: name=team%20a&plus=a%2Bb&eq=x%3Dy&path=a%2Fb" >/dev/null
tb=$(req "$E/$SRC/e3?tagging"); tg=$(inline "$(tags "$(rbody "$tb")")")
res=DIFF; [ "$(st "$tb")" = 200 ] && [ "$tg" = "eq=x=y; name=team a; path=a/b; plus=a+b" ] && res=SAME_AS_AWS
out "4c tags whose values contain a space, +, = and / | GET ?tagging $(st "$tb") tags=[$tg]" 4c "$res"

# CRC32 of the request body, from the trailer of a gzip stream (the trailer
# holds the CRC32 of the uncompressed data, least significant byte first).
hex=$(gzip -c "$TMP/acl-all.xml" | tail -c 8 | head -c 4 | od -An -tx1 | awk '{print $4, $3, $2, $1}')
esc=$(printf '%s\n' "$hex" | awk '{ for (i = 1; i <= NF; i++) { v = 0; for (j = 1; j <= length($i); j++) v = v * 16 + index("0123456789abcdef", substr($i, j, 1)) - 1; printf "\\%03o", v } }')
CRC=$(printf "$esc" | base64 | tr -d '\n')
r=$(req -X PUT "$E/$DST/a6?acl" -H "$XML" -H "x-amz-checksum-crc32: $CRC" --data-binary @"$TMP/acl-all.xml"); acl_check "$DST" a6
out "4d ACL in the body, with an x-amz-checksum-crc32 header (which the backup tool's SDK sends) | PUT ?acl $(st "$r") | $ACLTEXT" 4d "$(acl_result "$(code "$r")")"

echo "summary:$SUMMARY"
