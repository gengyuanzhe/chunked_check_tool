package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// main 解析 flag，调用 run。错误时 stderr + exit 1。
// 不给 -bkt 时扫描配置里的所有桶。-prefix 和 -retry 是扫描的起点，两者互斥；
// -retry 文件每行的格式（三字段均为 URL 编码态，读取时解码）：
// prefix\x1fkeyMarker\x1fversionIdMarker（空 marker = 从第一页扫）。
func main() {
	cfgPath := flag.String("c", "", "config yaml path")
	var opts options
	flag.StringVar(&opts.OnlyBucket, "bkt", "", "scan only this bucket; it must be listed in accounts (default: every bucket)")
	flag.StringVar(&opts.Prefix, "prefix", "", "list prefix of every bucket scanned (default empty = whole bucket)")
	flag.StringVar(&opts.RetryPath, "retry", "", "list_failed.txt of the bucket named by -bkt: go on scanning that bucket from the failed positions in it (needs -bkt)")
	flag.StringVar(&opts.ResumeDir, "resume-dir", "", "the directory of a run: finish the buckets in it that are not ok")
	flag.Parse()

	if *cfgPath == "" {
		fmt.Fprintln(os.Stderr, "usage: -c config.yaml [-bkt <bucket>] [-prefix <p> | -bkt <bucket> -retry <file>]")
		os.Exit(2)
	}

	if err := run(*cfgPath, opts); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// options 是 -c 之外的命令行参数。
type options struct {
	OnlyBucket string // -bkt；空 = 配置里的所有桶
	Prefix     string // -prefix
	RetryPath  string // -retry：某一个桶的 list_failed.txt
	ResumeDir  string // -resume-dir：一次运行的目录，补扫里面没扫完的桶
}

// checkOptions 检查参数能不能一起用。一个 retry 文件只属于一个桶，所以 -retry
// 要和 -bkt 一起给；它和 -prefix 都是扫描的起点，不能同时给。-resume-dir 的
// 扫描起点由每个桶自己的结果决定，所以它和 -prefix、-retry 都不能一起用。
func checkOptions(opts options) error {
	if opts.ResumeDir != "" {
		if opts.Prefix != "" {
			return fmt.Errorf("-resume-dir and -prefix cannot be used together")
		}
		if opts.RetryPath != "" {
			return fmt.Errorf("-resume-dir and -retry cannot be used together")
		}
	}
	if opts.RetryPath == "" {
		return nil
	}
	if opts.Prefix != "" {
		return fmt.Errorf("-retry and -prefix cannot be used together")
	}
	if opts.OnlyBucket == "" {
		return fmt.Errorf("-retry needs -bkt: a retry file belongs to one bucket")
	}
	return nil
}

// run 读配置，按参数扫描配置里的桶。
func run(cfgPath string, opts options) error {
	if err := checkOptions(opts); err != nil {
		return err
	}
	cfg, err := LoadConfig(cfgPath)
	if err != nil {
		return err
	}
	// 补扫的结果写回那一次运行的目录，不新建带时间戳的目录。
	if opts.ResumeDir != "" {
		info, err := os.Stat(opts.ResumeDir)
		if err != nil || !info.IsDir() {
			return fmt.Errorf("-resume-dir %s: not a directory", opts.ResumeDir)
		}
		if !isRunDir(opts.ResumeDir) {
			return fmt.Errorf("-resume-dir %s: not the directory of a run", opts.ResumeDir)
		}
		cfg.OutputDir = opts.ResumeDir
	}
	return runBatch(cfg, opts, os.Stdout, os.Stderr)
}

// isRunDir 报告 dir 是不是一次运行生成的目录：里面有整批的 run.log，并且这个文件
// 的内容里有账户列表。不能只看有没有 run.log：每个桶自己的子目录里也有一个。
func isRunDir(dir string) bool {
	log, err := os.ReadFile(filepath.Join(dir, "run.log"))
	return err == nil && strings.Contains(string(log), "=== accounts ===")
}

// resolveEntries 把 -prefix / -retry flag 解析成初始 RetryEntry 列表。
// 互斥规则：两者同时给报错。-retry 文件必须存在（预检，防半启动后失败）。
// -prefix 单值 = [{Prefix: prefix}]（markers 空，从第一页扫）。
// 两者都空 = [{Prefix: ""}]（root prefix，扫整个 bucket）。
func resolveEntries(prefix, retryPath string) ([]RetryEntry, error) {
	if prefix != "" && retryPath != "" {
		return nil, fmt.Errorf("-prefix and -retry are mutually exclusive")
	}
	if retryPath != "" {
		return readRetryEntries(retryPath)
	}
	if prefix != "" {
		return []RetryEntry{{Prefix: prefix}}, nil
	}
	return []RetryEntry{{Prefix: ""}}, nil
}

// printConfigSnapshot 打印配置快照。sk 掩码为 ***（对齐 chunked_check_tool/main.go:174-210）。
func printConfigSnapshot(w io.Writer, cfg *Config, bucket, prefix string) {
	fmt.Fprintf(w, "=== config ===\n")
	fmt.Fprintf(w, "bucket=%s\n", bucket)
	fmt.Fprintf(w, "prefix=%q\n", prefix)
	fmt.Fprintf(w, "endpoints=[%s]\n", strings.Join(cfg.Endpoints, ", "))
	fmt.Fprintf(w, "scheme=%s\n", cfg.Scheme)
	fmt.Fprintf(w, "ak=%s\n", cfg.AK)
	fmt.Fprintf(w, "sk=***\n")
	fmt.Fprintf(w, "list_type=%d\n", cfg.ListType)
	fmt.Fprintf(w, "list_concurrency=%d\n", cfg.ListConcurrency)
	fmt.Fprintf(w, "output_dir=%s\n", cfg.OutputDir)
	fmt.Fprintf(w, "output_dir_timestamp=%v\n", cfg.OutputDirTimestamp)
	fmt.Fprintf(w, "progress_interval=%d\n", cfg.ProgressInterval)
	fmt.Fprintf(w, "dial_timeout=%d\n", cfg.DialTimeout)
	fmt.Fprintf(w, "response_header_timeout=%d\n", cfg.ResponseHeaderTimeout)
	fmt.Fprintf(w, "debug_log=%v\n", cfg.DebugLog)
	fmt.Fprintf(w, "max_keys=%d\n", cfg.MaxKeys)
	fmt.Fprintf(w, "encoding_type_url=%v\n", cfg.EncodingTypeURL)
	fmt.Fprintf(w, "repair_next_vid_marker_on_short_response=%v\n", cfg.RepairNextVIDMarkerOnShortResponse)
	fmt.Fprintf(w, "failure_threshold=%d\n", cfg.FailureThreshold)
	fmt.Fprintf(w, "slow_mode_interval_sec=%d\n", cfg.SlowModeIntervalSec)
}
