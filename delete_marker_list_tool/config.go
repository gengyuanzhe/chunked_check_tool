package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Account 是一个账户：一组密钥和它下面的桶。
type Account struct {
	AK      string   `yaml:"ak"`
	SK      string   `yaml:"sk"`
	Buckets []string `yaml:"buckets"`
}

// Config 是 delete_marker_list_tool 的配置。工具只读取自己认识的字段，未知字段
// 会被 yaml.v3 忽略；accounts 是必填的，chunked_check_tool 的 config.yaml 里没有它。
type Config struct {
	Endpoints              []string `yaml:"endpoints"`
	Scheme                 string   `yaml:"scheme"`
	// AK、SK 不从配置文件读：批量执行时由 forBucket 按桶所属的账户填入。
	AK                     string   `yaml:"-"`
	SK                     string   `yaml:"-"`
	Accounts               []Account `yaml:"accounts"`
	ListType               int      `yaml:"list_type"`
	ListConcurrency         int      `yaml:"list_concurrency"`
	OutputDir               string   `yaml:"output_dir"`
	OutputDirTimestamp      bool     `yaml:"output_dir_timestamp"`
	ProgressInterval       int      `yaml:"progress_interval"`
	DialTimeout            int64    `yaml:"dial_timeout"`
	ResponseHeaderTimeout  int64    `yaml:"response_header_timeout"`
	LatencyWindowSec       int      `yaml:"latency_window_sec"`
	DebugLog               bool     `yaml:"debug_log"`
	MaxKeys                int32    `yaml:"max_keys"`
	EncodingTypeURL        bool     `yaml:"encoding_type_url"`
	RepairNextVIDMarkerOnShortResponse bool `yaml:"repair_next_vid_marker_on_short_response"`
	FailureThreshold        int      `yaml:"failure_threshold"`
	SlowModeIntervalSec    int64    `yaml:"slow_mode_interval_sec"`
}

// LoadConfig 读 YAML 配置并应用默认值 + 校验。timestamp 后缀逻辑对齐
// chunked_check_tool/config.go:93-106：trim trailing /，append _<stamp>
// 作为同级后缀（不是子目录嵌套）。
func LoadConfig(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}
	var cfg Config
	if err := yaml.Unmarshal(b, &cfg); err != nil {
		return nil, fmt.Errorf("parse config %s: %w", path, err)
	}

	// 默认值（与 chunked_check_tool 对齐）。
	if cfg.Scheme == "" {
		cfg.Scheme = "http"
	}
	// list_type 是模式选择（正确性关键），不给默认值，必须显式 1 或 2。
	if cfg.ListConcurrency == 0 {
		cfg.ListConcurrency = 8
	}
	if cfg.OutputDir == "" {
		cfg.OutputDir = "."
	}
	// OutputDirTimestamp 默认 true：yaml.v3 对未提供的 bool 字段零值为 false，
	// 需在反序列化后用一个 sentinel 判断"是否被显式设置"。这里用先探测 YAML
	// raw map 的方式拿到显式标志。
	raw := map[string]any{}
	_ = yaml.Unmarshal(b, &raw)
	if v, ok := raw["output_dir_timestamp"]; ok {
		if b, ok := v.(bool); ok {
			cfg.OutputDirTimestamp = b
		}
	} else {
		cfg.OutputDirTimestamp = true
	}
	if cfg.ProgressInterval == 0 {
		cfg.ProgressInterval = 5000
	}
	if cfg.DialTimeout == 0 {
		cfg.DialTimeout = 10
	}
	// LatencyWindowSec 默认 60s（1min 窗口式时延统计）。0 视为默认。
	if cfg.LatencyWindowSec == 0 {
		cfg.LatencyWindowSec = 60
	}
	// FailureThreshold 默认 3：连续失败 3 次后 worker 进入慢速模式。
	// 0 视为默认——必填校验对 0 无意义，用 sentinel 改写。
	if cfg.FailureThreshold == 0 {
		cfg.FailureThreshold = 3
	}
	// SlowModeIntervalSec 默认 60s——1 分钟一条 entry，足够 S3 节点重启/恢复。
	if cfg.SlowModeIntervalSec == 0 {
		cfg.SlowModeIntervalSec = 60
	}
	// ResponseHeaderTimeout 默认 0（不限），不在此强制。

	// 校验。
	if len(cfg.Endpoints) == 0 {
		return nil, fmt.Errorf("config: endpoints must have at least one entry")
	}
	if cfg.Scheme != "http" && cfg.Scheme != "https" {
		return nil, fmt.Errorf("config: scheme must be http or https, got %q", cfg.Scheme)
	}
	if err := validateAccounts(cfg.Accounts); err != nil {
		return nil, err
	}
	if cfg.ListType != 1 && cfg.ListType != 2 {
		return nil, fmt.Errorf("config: list_type must be 1 or 2, got %d", cfg.ListType)
	}
	if cfg.ListConcurrency < 1 {
		return nil, fmt.Errorf("config: list_concurrency must be >= 1, got %d", cfg.ListConcurrency)
	}
	if cfg.ProgressInterval < 1 {
		return nil, fmt.Errorf("config: progress_interval must be >= 1, got %d", cfg.ProgressInterval)
	}
	if cfg.LatencyWindowSec < 1 {
		return nil, fmt.Errorf("config: latency_window_sec must be >= 1, got %d", cfg.LatencyWindowSec)
	}
	if cfg.FailureThreshold < 1 {
		return nil, fmt.Errorf("config: failure_threshold must be >= 1, got %d", cfg.FailureThreshold)
	}
	if cfg.SlowModeIntervalSec < 1 {
		return nil, fmt.Errorf("config: slow_mode_interval_sec must be >= 1, got %d", cfg.SlowModeIntervalSec)
	}
	// max_keys: 必填，范围 1..1000（S3 上限 1000，超过服务端截断）。
	// 必填而非默认——客户端需要显式页大小才能用"返回数<max_keys && truncated"判定
	// 服务端翻页 quirk（异常 short response）。
	if cfg.MaxKeys < 1 || cfg.MaxKeys > 1000 {
		return nil, fmt.Errorf("config: max_keys must be 1..1000, got %d", cfg.MaxKeys)
	}

	// timestamp 后缀。
	if cfg.OutputDirTimestamp {
		cfg.OutputDir = applyTimestampSuffix(cfg.OutputDir)
	}

	return &cfg, nil
}

// applyTimestampSuffix 在 output_dir 末尾追加 _<YYYYMMDD_HHMMSS> 作为
// 同级后缀。先 trim trailing / 或 \。
func applyTimestampSuffix(dir string) string {
	d := strings.TrimRight(dir, "/\\")
	return d + "_" + time.Now().Format("20060102_150405")
}

// helper 用于测试：返回不带时间戳的 base 名，校验同级后缀形式。
func outputDirBase(dir string) string {
	return filepath.Base(dir)
}

// validateAccounts 检查 accounts 列表：至少一项；每一项的 ak、sk、buckets 都填了；
// 桶名能当目录名（每个桶的结果放在以桶名命名的子目录里）；同一个桶名只出现一次。
func validateAccounts(accounts []Account) error {
	if len(accounts) == 0 {
		return fmt.Errorf("config: accounts must have at least one entry")
	}
	seen := make(map[string]bool)
	for i, a := range accounts {
		if a.AK == "" || a.SK == "" || len(a.Buckets) == 0 {
			return fmt.Errorf("config: accounts[%d]: ak, sk and buckets are required", i)
		}
		for _, bkt := range a.Buckets {
			if bkt == "" || bkt == "." || bkt == ".." || strings.ContainsAny(bkt, `/\`) {
				return fmt.Errorf("config: bucket %q cannot be used as a directory name", bkt)
			}
			if seen[bkt] {
				return fmt.Errorf("config: bucket %q is listed more than once", bkt)
			}
			seen[bkt] = true
		}
	}
	return nil
}

// forBucket 返回扫描 bucket 时用的配置：密钥取自 bucket 所属的账户，输出目录是
// 整批的目录（cfg.OutputDir）下以桶名命名的子目录，不再加时间戳。其余配置项不变。
func (cfg *Config) forBucket(bucket string) *Config {
	bcfg := *cfg
	for _, a := range cfg.Accounts {
		for _, b := range a.Buckets {
			if b == bucket {
				bcfg.AK, bcfg.SK = a.AK, a.SK
			}
		}
	}
	bcfg.OutputDir = filepath.Join(cfg.OutputDir, bucket)
	bcfg.OutputDirTimestamp = false
	return &bcfg
}

// buckets 按配置里的顺序返回所有桶；only 非空时只返回它，它不在配置里时报错。
func (cfg *Config) buckets(only string) ([]string, error) {
	var out []string
	for _, a := range cfg.Accounts {
		for _, b := range a.Buckets {
			if only == "" || b == only {
				out = append(out, b)
			}
		}
	}
	if only != "" && len(out) == 0 {
		return nil, fmt.Errorf("bucket %q is not listed in accounts", only)
	}
	return out, nil
}
