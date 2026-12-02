package main

import (
	"fmt"
	"math"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Multipart check modes (multipart_check_mode): how multipart objects are
// checked for chunked corruption in check mode.
const (
	// MultipartCheckModeOff writes every multipart object to mp.txt
	// unverified — no probes.
	MultipartCheckModeOff = 0
	// MultipartCheckModeOffset asks the server for real part boundaries: LIST
	// requests carry internal-list-mp-offset: true and multipart ETags come
	// back as <md5>-<partcnt>-<off0>|<off1>|..., each part start is probed.
	// ETags that don't parse (server without the feature) go to
	// list_parse_failed.txt.
	MultipartCheckModeOffset = 1
)

// defaultJournalCheckpointIntervalSec is journal_checkpoint_interval_sec
// when the config leaves it out: 1 hour.
const defaultJournalCheckpointIntervalSec = 3600

// defaultProgressIntervalSec is progress_interval_sec when the config
// leaves it out: one progress line every 10 seconds.
const defaultProgressIntervalSec = 10

// defaultInflightThresholdSec is inflight_threshold_sec when the config
// leaves it out: a worker whose request has been open for 10 seconds is
// named on the progress line.
const defaultInflightThresholdSec = 10

// defaultResponseHeaderTimeoutSec is response_header_timeout when the
// config leaves it out.
const defaultResponseHeaderTimeoutSec = 30

type Config struct {
	Endpoints          []string `yaml:"endpoints"`
	Scheme             string   `yaml:"scheme"`
	AK                 string   `yaml:"ak"`
	SK                 string   `yaml:"sk"`
	ListConcurrency    int      `yaml:"list_concurrency"`
	CheckConcurrency   int      `yaml:"check_concurrency"`
	OutputDir          string   `yaml:"output_dir"`
	OutputDirTimestamp bool     `yaml:"output_dir_timestamp"`
	// BackupOutputDir is the output directory for -backup-file mode. Kept
	// separate from OutputDir so a single config can drive both list/check
	// runs and backup runs without their result files mixing. Required when
	// running in backup mode (main.go enforces); ignored by list/check modes.
	// When OutputDirTimestamp is true, a sibling-suffix stamp is applied to
	// BackupOutputDir the same way it is to OutputDir.
	BackupOutputDir       string `yaml:"backup_output_dir"`
	IsCheck               bool   `yaml:"is_check"`
	IsSuccessLog          bool   `yaml:"is_success_log"`
	MultipartCheckMode    int    `yaml:"multipart_check_mode"`
	IsMultipartSuccessLog bool   `yaml:"is_multipart_success_log"`
	// WholeObjectProbeThreshold is the byte cutoff for the small-object
	// fast-path: when 0 < task.Size <= threshold, verify() issues one
	// RangeGetAt(0, threshold) reading the whole object and matches both
	// chunkSigRe and trailerRe against that single body. Objects larger
	// than threshold fall back to the multi-probe matrix (head + boundary
	// + tail). A 0 in the config file is the default, 1024: LoadConfig
	// fills it in, so the fast-path is always on. A negative value is
	// rejected.
	WholeObjectProbeThreshold int   `yaml:"whole_object_probe_threshold"`
	NodeIsolateThreshold      int64 `yaml:"node_isolate_threshold"`
	NodeRecoverProbeInterval  int64 `yaml:"node_recover_probe_interval"`
	DialTimeout               int64 `yaml:"dial_timeout"`
	// ResponseHeaderTimeout is how long a request waits for the server's
	// response headers before it is given up. It bounds every request, and
	// it is the only bound LIST, HEAD and GET have. Absent in the file is
	// defaultResponseHeaderTimeoutSec; an explicit 0 is no timeout at all;
	// negative is rejected. A Config built without LoadConfig has 0.
	ResponseHeaderTimeout int64 `yaml:"response_header_timeout"`
	// ProgressIntervalSec is the time between two progress lines. A float
	// so that tests can tick in fractions of a second. Default 10; 0
	// (absent) = default, negative rejected.
	ProgressIntervalSec float64 `yaml:"progress_interval_sec"`
	// InflightThresholdSec is how long a worker's request must be open
	// before the progress line names the worker (the inflight line). A
	// float for the same reason. Default 10; 0 (absent) = default,
	// negative rejected.
	InflightThresholdSec float64 `yaml:"inflight_threshold_sec"`
	ObjChCapacity        int     `yaml:"obj_ch_capacity"`
	OutputChCapacity     int     `yaml:"output_ch_capacity"`
	BackupBucket         string  `yaml:"backup_bucket"`
	// MaxKeys is the LIST page size AND the threshold for the
	// short-response quirk detection (IsTruncated but fewer entries than
	// requested — a server pagination quirk signal). Defaults to 1000 when
	// left out (the S3 wire max); otherwise 1..1000, since anything above is
	// silently truncated server-side, which would skew the detection. A
	// Config built without LoadConfig keeps the zero value, which disables
	// the detection (see checkShortResponse).
	MaxKeys int32 `yaml:"max_keys"`
	// EncodingTypeURL adds EncodingType=url to LIST requests: the server
	// then URL-encodes key/prefix/marker fields on the wire, which keeps
	// XML 1.0-illegal control bytes (\x1f etc.) in keys from tearing the
	// page's XML deserialization. The SDK does NOT auto-decode; the
	// s3client egress (boundary A) decodes everything back to raw form,
	// so the rest of the tool always sees decoded keys. Probe the server
	// first — a server that ignores the parameter is fine, one that
	// mis-handles it is not.
	EncodingTypeURL bool `yaml:"encoding_type_url"`
	// DebugLog turns on one diagnostic line per LIST request (request
	// marker, response counts/next marker, error) at Debug level into
	// run.log. Off by default: zero cost when silent.
	DebugLog bool `yaml:"debug_log"`
	// LatencyWindowSec is how long a period the latency figures on the
	// scan modes' progress line cover, for LIST (latency_avg_ms/
	// latency_max_ms) and GET (get_latency_avg_ms/get_latency_max_ms)
	// alike. Nothing is averaged over the whole run: a long run's average
	// gets diluted by early spikes and hides current-batch health. Default
	// 60s; 0 (absent) = default, negative rejected.
	LatencyWindowSec int `yaml:"latency_window_sec"`
	// JournalCheckpointIntervalSec is the time between two journal
	// checkpoints in S3-listing scans: a kill -9 loses at most one interval
	// of scan progress. Default 3600 (1 hour); 0 (absent) = default,
	// negative rejected.
	JournalCheckpointIntervalSec int64 `yaml:"journal_checkpoint_interval_sec"`
}

func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	var cfg Config
	// Default ON: is_check. A config file that does not have the key lists
	// and checks. Until 2026-12-01 the zero value was left in place, so a
	// file that merely omitted the line listed without checking anything,
	// although README and AGENTS.md gave the default as true. Same
	// mechanism as output_dir_timestamp below: yaml.Unmarshal only
	// overwrites fields present in the YAML doc, so pre-setting true here
	// means an absent key yields true while an explicit false still wins.
	cfg.IsCheck = true
	// Default ON: append a timestamp suffix to output_dir each run unless the
	// user explicitly sets output_dir_timestamp: false. yaml.Unmarshal only
	// overwrites fields present in the YAML doc, so pre-setting true here
	// means an absent key yields true while an explicit false still wins.
	cfg.OutputDirTimestamp = true
	// Default 30s: response_header_timeout, the bound on every read. It has
	// to be preset like the two above rather than filled in below, because
	// below there is no telling an explicit 0 — no timeout at all, the
	// operator's call — from an absent key.
	cfg.ResponseHeaderTimeout = defaultResponseHeaderTimeoutSec
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	if len(cfg.Endpoints) == 0 {
		return nil, fmt.Errorf("endpoints must not be empty")
	}
	if cfg.Scheme == "" {
		cfg.Scheme = "http"
	}
	// scheme is compared with "https" exactly as written (the secure flag of
	// NewAWSClient), so any other spelling would quietly give a plain http
	// connection: HTTPS, ftp and http:// alike.
	if cfg.Scheme != "http" && cfg.Scheme != "https" {
		return nil, fmt.Errorf("scheme must be http or https (got %q)", cfg.Scheme)
	}
	if cfg.OutputDir == "" {
		cfg.OutputDir = "."
	}
	if cfg.OutputDirTimestamp {
		// Sibling-suffix form: ./out → ./out_20260908_175201. Every run gets
		// its own directory so repeated runs never append into the same files
		// and mix results. Trailing separators are trimmed first — ./out/
		// must not become a subdir named "_<stamp>" inside ./out. The same
		// stamp is applied to BackupOutputDir when configured, so a run that
		// uses both directories lands in a matched pair
		// (./out_<stamp>, ./backup_<stamp>).
		stamp := time.Now().Format("20060102_150405")
		cfg.OutputDir = strings.TrimRight(cfg.OutputDir, "/\\") + "_" + stamp
		if cfg.BackupOutputDir != "" {
			cfg.BackupOutputDir = strings.TrimRight(cfg.BackupOutputDir, "/\\") + "_" + stamp
		}
	}
	if cfg.ListConcurrency <= 0 {
		cfg.ListConcurrency = 8
	}
	if cfg.CheckConcurrency <= 0 {
		cfg.CheckConcurrency = 16
	}
	if cfg.ProgressIntervalSec < 0 || math.IsNaN(cfg.ProgressIntervalSec) || math.IsInf(cfg.ProgressIntervalSec, 0) {
		return nil, fmt.Errorf("progress_interval_sec must be a finite number of seconds >= 0 (got %v)", cfg.ProgressIntervalSec)
	}
	if cfg.ProgressIntervalSec == 0 {
		cfg.ProgressIntervalSec = defaultProgressIntervalSec
	}
	if cfg.InflightThresholdSec < 0 || math.IsNaN(cfg.InflightThresholdSec) || math.IsInf(cfg.InflightThresholdSec, 0) {
		return nil, fmt.Errorf("inflight_threshold_sec must be a finite number of seconds >= 0 (got %v)", cfg.InflightThresholdSec)
	}
	if cfg.InflightThresholdSec == 0 {
		cfg.InflightThresholdSec = defaultInflightThresholdSec
	}
	// Small-object fast-path threshold. 0 in YAML and an absent field are
	// the same thing here, both take the default. Negative values are
	// rejected below.
	if cfg.WholeObjectProbeThreshold == 0 {
		cfg.WholeObjectProbeThreshold = 1024
	}
	if cfg.MultipartCheckMode < MultipartCheckModeOff || cfg.MultipartCheckMode > MultipartCheckModeOffset {
		return nil, fmt.Errorf("multipart_check_mode must be 0 (off) or 1 (offset), got %d", cfg.MultipartCheckMode)
	}
	if cfg.WholeObjectProbeThreshold < 0 {
		return nil, fmt.Errorf("whole_object_probe_threshold must be >= 0 (got %d)", cfg.WholeObjectProbeThreshold)
	}
	// Node isolation threshold: how many process-wide node-fault errors a
	// node must accumulate before it is isolated. 0 (absent) defaults to 3;
	// 1 restores the legacy isolate-on-first-fault behavior.
	if cfg.NodeIsolateThreshold == 0 {
		cfg.NodeIsolateThreshold = 3
	}
	if cfg.NodeIsolateThreshold < 0 {
		return nil, fmt.Errorf("node_isolate_threshold must be >= 1 (got %d)", cfg.NodeIsolateThreshold)
	}
	// Node recovery probe interval in seconds. 0 and an absent field both
	// take the default, 60.
	if cfg.NodeRecoverProbeInterval == 0 {
		cfg.NodeRecoverProbeInterval = 60
	}
	if cfg.NodeRecoverProbeInterval < 0 {
		return nil, fmt.Errorf("node_recover_probe_interval must be >= 0 seconds (got %d)", cfg.NodeRecoverProbeInterval)
	}
	// DialTimeout caps a single TCP dial attempt against an endpoint. Default
	// 10s, and 0 in the config file is the same as leaving it out: without a
	// cap a black-hole IP (unrouted, no RST) hangs ~75s on macOS / ~127s on
	// Linux (OS default SYN retries). Negative is invalid.
	if cfg.DialTimeout == 0 {
		cfg.DialTimeout = 10
	}
	if cfg.DialTimeout < 0 {
		return nil, fmt.Errorf("dial_timeout must be >= 0 seconds (got %d)", cfg.DialTimeout)
	}
	// ResponseHeaderTimeout is the bound on every read: a server that
	// accepts the request and never answers is given up on once it passes.
	// The default (preset above, 30s) stands unless the file says otherwise;
	// 0 in the file means no timeout at all.
	if cfg.ResponseHeaderTimeout < 0 {
		return nil, fmt.Errorf("response_header_timeout must be >= 0 seconds (got %d)", cfg.ResponseHeaderTimeout)
	}
	// max_keys: absent (0) = 1000, the S3 wire max; otherwise 1..1000.
	if cfg.MaxKeys == 0 {
		cfg.MaxKeys = 1000
	}
	if cfg.MaxKeys < 1 || cfg.MaxKeys > 1000 {
		return nil, fmt.Errorf("max_keys must be 1..1000 (got %d)", cfg.MaxKeys)
	}
	// Windowed latency stats window. Absent (0) = 60s default; negative is
	// meaningless and rejected.
	if cfg.LatencyWindowSec == 0 {
		cfg.LatencyWindowSec = 60
	}
	if cfg.LatencyWindowSec < 0 {
		return nil, fmt.Errorf("latency_window_sec must be >= 1 seconds (got %d)", cfg.LatencyWindowSec)
	}
	// Journal checkpoint interval in seconds; absent (0) = the default.
	// Negative is meaningless and rejected.
	if cfg.JournalCheckpointIntervalSec == 0 {
		cfg.JournalCheckpointIntervalSec = defaultJournalCheckpointIntervalSec
	}
	if cfg.JournalCheckpointIntervalSec < 0 {
		return nil, fmt.Errorf("journal_checkpoint_interval_sec must be >= 1 seconds (got %d)", cfg.JournalCheckpointIntervalSec)
	}
	return &cfg, nil
}

// secondsFromConfig turns one of the float-second config values into a
// duration. Zero (a Config built without LoadConfig, or 0 in the file,
// which LoadConfig replaces), a value that rounds to less than a nanosecond,
// and a value that is not a finite number all give the default.
func secondsFromConfig(v, def float64) time.Duration {
	if v <= 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return time.Duration(def) * time.Second
	}
	if d := math.Round(v * float64(time.Second)); d >= 1 {
		return time.Duration(d)
	}
	return time.Duration(def) * time.Second
}

// inflightThreshold is cfg's inflight_threshold_sec as a duration; a Config
// built without LoadConfig leaves it zero and gets the default.
func inflightThreshold(cfg *Config) time.Duration {
	return secondsFromConfig(cfg.InflightThresholdSec, defaultInflightThresholdSec)
}
