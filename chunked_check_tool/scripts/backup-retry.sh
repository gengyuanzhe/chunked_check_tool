#!/usr/bin/env bash
#
# backup-retry — 从一次被中断的 -backup-file 运行中生成重跑输入。
#
# 用法：
#   scripts/backup-retry.sh <kill轮backup_output_dir> <原始输入文件> [输出文件]
#
# 参数：
#   <kill轮backup_output_dir>  被 kill 的那一轮的 backup_output_dir
#                               （output_dir_timestamp=true 时为 backup_output_dir_<时间戳>）
#   <原始输入文件>              那一轮用 -backup-file 传入的文件
#   [输出文件]                   默认 retry.txt
#
# 原理：
#   - backup 模式没有 journal 快照，靠原输入和结果文件按 key 求差集。
#   - 只有 backup_ok.txt 里的对象算完成（中转 + ETag 终验都通过）。
#   - backup_failed.txt / mismatch.txt / parse_failed.txt 不算完成——它们表示
#     "处理不了"，不是对对象的定论。
#   - 只比每行第 2 个字段（key），不比整行：对象在两轮之间被改写时结果行没有
#     分段边界，按整行比永远对不上。
#
# 生成后续跑：
#   ./chunked_check_tool -c cfg.yaml -bkt <bucket> -backup-file <输出文件>
#
# 收敛判据：最新一轮的 backup_failed.txt 为空。
#
# 注意：kill 会在备份桶遗留未完成的多段上传（kill 时 AbortMultipart 不执行），
# 普通 LIST 不可见，需 ListMultipartUploads 排查清理。

set -euo pipefail

usage() {
    cat >&2 <<EOF
用法: $0 <kill轮backup_output_dir> <原始输入文件> [输出文件]
  kill轮backup_output_dir  被 kill 的那一轮的 backup_output_dir
  原始输入文件              那一轮用 -backup-file 传入的文件
  输出文件                  默认 retry.txt
EOF
    exit 2
}

[ $# -ge 2 ] || usage

D="$1"
IN="$2"
OUT="${3:-retry.txt}"

if [ ! -d "$D" ]; then
    echo "错误: 目录不存在: $D" >&2
    exit 1
fi
# -backup-file 的运行在处理第一个对象之前就创建 backup_ok.txt。目录里没有这个文件，
# 说明目录传错了，或者那一轮还没开始处理对象就退出了。
if [ ! -f "$D/backup_ok.txt" ]; then
    echo "错误: 目录里没有 backup_ok.txt: ${D}（请确认它是被杀那一轮的 backup_output_dir；那一轮如果还没开始处理对象就退出了，直接重跑原输入文件即可）" >&2
    exit 1
fi
if [ ! -f "$IN" ]; then
    echo "错误: 输入文件不存在: $IN" >&2
    exit 1
fi

W=$(mktemp -d)
trap 'rm -rf "$W"' EXIT

export LC_ALL=C
US=$(printf '\037')

# 末行没换行符 = 被 kill 时写了一半，去掉这一行。
drop_torn() {
    { if [ -s "$1" ] && [ -n "$(tail -c 1 "$1")" ]; then sed '$d' "$1"; else cat "$1"; fi; } 2>/dev/null
}

echo "== 生成重跑输入 ==" >&2
echo "  kill 轮目录: $D" >&2
echo "  原始输入:    $IN" >&2
echo "  输出文件:    $OUT" >&2

# 1) 有定论的对象（只有 backup_ok.txt），按 key 排序
drop_torn "$D/backup_ok.txt" | sort -t "$US" -k2,2 > "$W/done.bykey"

done_count=$(wc -l < "$W/done.bykey" | tr -d ' ')
total_count=$(wc -l < "$IN" | tr -d ' ')

echo "  原始输入行数:   $total_count" >&2
echo "  已完成行数:     $done_count" >&2

# 2) 原输入按 key 排序
sort -t "$US" -k2,2 "$IN" > "$W/input.bykey"

# 3) 关联，只留没有定论的行。join 把关联字段（key）放在行首，前两个字段换回来。
join -t "$US" -1 2 -2 2 -v 1 "$W/input.bykey" "$W/done.bykey" \
  | awk -F "$US" -v OFS="$US" '{ k = $1; $1 = $2; $2 = k; print }' > "$OUT"

retry_count=$(wc -l < "$OUT" | tr -d ' ')
echo "  重跑输入行数:   $retry_count" >&2
echo "" >&2
echo "续跑命令:" >&2
echo "  ./chunked_check_tool -c cfg.yaml -bkt <bucket> -backup-file $OUT" >&2
