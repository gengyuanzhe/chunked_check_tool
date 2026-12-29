package main

import (
	"fmt"
	"math"
	"os"
	"sort"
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

// defaultListCheckpointIntervalSec is list_checkpoint_interval_sec
// when the config leaves it out: 30 minutes.
const defaultListCheckpointIntervalSec = 1800

// defaultCheckCheckpointIntervalSec is check_checkpoint_interval_sec when
// the config leaves it out: one checkpoint a minute, as for a backup run.
const defaultCheckCheckpointIntervalSec = 60

// defaultBackupCheckpointIntervalSec is backup_checkpoint_interval_sec when
// the config leaves it out: one checkpoint a minute. Each one costs a flush
// of the result files, and a kill costs up to one interval of redone work.
const defaultBackupCheckpointIntervalSec = 60

// defaultProgressIntervalSec is progress_interval_sec when the config
// leaves it out: one progress line every 10 seconds.
const defaultProgressIntervalSec = 10

// defaultInflightThresholdSec is inflight_threshold_sec when the config
// leaves it out: a worker whose request has been open for 10 seconds is
// named on the progress line.
const defaultInflightThresholdSec = 10

// defaultFailureThreshold is failure_threshold when the config leaves it
// out: this many consecutive failures switch a worker into slow mode.
const defaultFailureThreshold = 3

// defaultSlowModeIntervalSec is slow_mode_interval_sec when the config
// leaves it out: a worker in slow mode waits this long between requests.
const defaultSlowModeIntervalSec = 60

// defaultResponseHeaderTimeoutSec is response_header_timeout when the
// config leaves it out.
const defaultResponseHeaderTimeoutSec = 30

// Account is one account: a pair of keys and the buckets under it.
type Account struct {
	AK      string   `yaml:"ak"`
	SK      string   `yaml:"sk"`
	Buckets []string `yaml:"buckets"`
}

type Config struct {
	Endpoints []string `yaml:"endpoints"`
	Scheme    string   `yaml:"scheme"`
	// AK and SK are not read from the file: forBucket fills them in with
	// the keys of the account its bucket is listed in.
	AK                 string    `yaml:"-"`
	SK                 string    `yaml:"-"`
	Accounts           []Account `yaml:"accounts"`
	ListConcurrency    int       `yaml:"list_concurrency"`
	CheckConcurrency   int       `yaml:"check_concurrency"`
	OutputDir          string    `yaml:"output_dir"`
	OutputDirTimestamp bool      `yaml:"output_dir_timestamp"`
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
	// BackupBuckets maps each source bucket to the backup bucket its
	// corrupted objects are relayed into. BackupBucket is not read from the
	// file: forBucket fills it in with the entry of the bucket being
	// processed.
	BackupBuckets map[string]string `yaml:"backup_buckets"`
	BackupBucket  string            `yaml:"-"`
	// preflightTolerant is not read from the file. A run over several
	// buckets sets it before every bucket after the first one it works on:
	// the check before the bucket then goes on when an endpoint does not
	// answer and another does (preflightCheck). healthyEndpoints, one entry
	// per endpoint, is what that check found: whether the endpoint answered.
	preflightTolerant bool
	healthyEndpoints  []bool
	// CreateBackupBucket makes a backup create a backup bucket that is not
	// there before it starts. Off unless the config sets it.
	CreateBackupBucket bool `yaml:"create_backup_bucket"`
	// VerifyBackupMetadata makes a backup read the backup object's content
	// headers, tags and access permissions back after writing them, and
	// compare them with what it uploaded; a row that differs is recorded in
	// backup_failed.txt with stage=verify (backup_verify.go). On unless the
	// config sets it to false (LoadConfig pre-sets true, like is_check). A
	// Config built without LoadConfig keeps the zero value: no read-back.
	VerifyBackupMetadata bool `yaml:"verify_backup_metadata"`
	// SigV4CollapseSpaces says whether the signature folds the consecutive
	// spaces of a header value into one (the SigV4 rule, and the storage's
	// default). false signs over the value as it is sent, its edges trimmed,
	// for a storage whose switch is off (sigv4_spaces.go). On unless the
	// config sets it to false (LoadConfig pre-sets true). A Config built
	// without LoadConfig keeps the zero value: no folding.
	SigV4CollapseSpaces bool `yaml:"sigv4_collapse_spaces"`
	// SigV4SignContentHeaders says whether the six standard content headers
	// of a backup upload take part in the signature. On unless the config
	// sets it to false (LoadConfig pre-sets true). A Config built without
	// LoadConfig keeps the zero value: they do not.
	SigV4SignContentHeaders bool `yaml:"sigv4_sign_content_headers"`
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
	// progress line cover: LIST (list_avg_ms/list_max_ms) and GET
	// (get_avg_ms/get_max_ms) alike, in every mode that prints them.
	// Nothing is averaged over the whole run: a long run's average gets
	// diluted by early spikes and hides current-batch health. Default 60s;
	// 0 (absent) = default, negative rejected.
	LatencyWindowSec int `yaml:"latency_window_sec"`
	// The three checkpoint intervals, in the order of the stages: the scan's
	// snapshot, the check-file mode's checkpoint, the backup mode's.
	// ListCheckpointIntervalSec is the time between two snapshots of a scan:
	// a kill -9 loses at most one interval of scan progress. Default 1800
	// (30 minutes); 0 (absent) = default, negative rejected.
	ListCheckpointIntervalSec int64 `yaml:"list_checkpoint_interval_sec"`
	// CheckCheckpointIntervalSec is the time between two checkpoints of a
	// -check-file run: each records the last row of the run's list before
	// which every row is handled, so a kill -9 loses at most one interval of
	// work. Default 60; 0 (absent) = default, negative rejected.
	CheckCheckpointIntervalSec int64 `yaml:"check_checkpoint_interval_sec"`
	// BackupCheckpointIntervalSec is the time between two checkpoints of a
	// backup run: each records the last row of the run's list before which
	// every row is handled, so a kill -9 loses at most one interval of
	// work. Default 60; 0 (absent) = default, negative rejected.
	BackupCheckpointIntervalSec int64 `yaml:"backup_checkpoint_interval_sec"`
	// FailureThreshold is how many consecutive failures a worker allows
	// before it switches to slow mode (waiting between requests instead of
	// carrying the failure to the result files). Default 3; 0 (absent) =
	// default, negative rejected. A Config built without LoadConfig keeps
	// 0, which means no slow mode.
	FailureThreshold int `yaml:"failure_threshold"`
	// SlowModeIntervalSec is how long a worker in slow mode waits between
	// two requests. A float so that tests can use fractions of a second.
	// Default 60; 0 (absent) = default, negative, NaN and infinity rejected.
	SlowModeIntervalSec float64 `yaml:"slow_mode_interval_sec"`
	// The three regexes a run decides corruption with (checker.go). An
	// absent or empty key keeps the built-in pattern; one that does not
	// compile is rejected by LoadConfig.
	ChunkSigRegex      string `yaml:"chunk_sig_regex"`
	TrailerRegex       string `yaml:"trailer_regex"`
	ChunkSizeLineRegex string `yaml:"chunk_size_line_regex"`
	// corruption is the three regexes above, compiled. LoadConfig compiles
	// them once and keeps them here, so a run has this one set: every
	// checker and the config snapshot use it (Config.patterns). A Config
	// built without LoadConfig leaves it nil.
	corruption *corruptionPatterns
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
	// Default ON: verify_backup_metadata, the read-back of the backup
	// object's metadata. Same mechanism: an absent key yields true, an
	// explicit false wins.
	cfg.VerifyBackupMetadata = true
	// Default ON: sigv4_collapse_spaces, the SigV4 rule the storage's own
	// switch defaults to. Same mechanism: an absent key yields true, an
	// explicit false wins.
	cfg.SigV4CollapseSpaces = true
	// Default ON: sigv4_sign_content_headers, the SigV4 default of signing
	// every header. Same mechanism.
	cfg.SigV4SignContentHeaders = true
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
	if err := validateAccounts(cfg.Accounts); err != nil {
		return nil, err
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
	// The three checkpoint intervals, in the order of the stages: the scan's
	// snapshot, the check-file mode's checkpoint, the backup mode's. For each,
	// absent (0) is the default and a negative value is rejected.
	if cfg.ListCheckpointIntervalSec == 0 {
		cfg.ListCheckpointIntervalSec = defaultListCheckpointIntervalSec
	}
	if cfg.ListCheckpointIntervalSec < 0 {
		return nil, fmt.Errorf("list_checkpoint_interval_sec must be >= 1 seconds (got %d)", cfg.ListCheckpointIntervalSec)
	}
	if cfg.CheckCheckpointIntervalSec == 0 {
		cfg.CheckCheckpointIntervalSec = defaultCheckCheckpointIntervalSec
	}
	if cfg.CheckCheckpointIntervalSec < 0 {
		return nil, fmt.Errorf("check_checkpoint_interval_sec must be >= 1 seconds (got %d)", cfg.CheckCheckpointIntervalSec)
	}
	if cfg.BackupCheckpointIntervalSec == 0 {
		cfg.BackupCheckpointIntervalSec = defaultBackupCheckpointIntervalSec
	}
	if cfg.BackupCheckpointIntervalSec < 0 {
		return nil, fmt.Errorf("backup_checkpoint_interval_sec must be >= 1 seconds (got %d)", cfg.BackupCheckpointIntervalSec)
	}
	// Slow mode. failure_threshold: how many consecutive failures before a
	// worker slows down; absent (0) = 3, negative rejected.
	if cfg.FailureThreshold < 0 {
		return nil, fmt.Errorf("failure_threshold must be >= 0 (got %d)", cfg.FailureThreshold)
	}
	if cfg.FailureThreshold == 0 {
		cfg.FailureThreshold = defaultFailureThreshold
	}
	// slow_mode_interval_sec: how long a slow worker waits between requests;
	// absent (0) = 60, and negative, NaN and infinity are rejected — same
	// shape as progress_interval_sec above.
	if cfg.SlowModeIntervalSec < 0 || math.IsNaN(cfg.SlowModeIntervalSec) || math.IsInf(cfg.SlowModeIntervalSec, 0) {
		return nil, fmt.Errorf("slow_mode_interval_sec must be a finite number of seconds >= 0 (got %v)", cfg.SlowModeIntervalSec)
	}
	if cfg.SlowModeIntervalSec == 0 {
		cfg.SlowModeIntervalSec = defaultSlowModeIntervalSec
	}
	// The corruption regexes. Absent or empty keeps the built-in pattern;
	// one that does not compile stops the run here, before any worker. The
	// set compiled here is the one the whole run decides with.
	cfg.corruption, err = compilePatterns(&cfg)
	if err != nil {
		return nil, err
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

// validateAccounts checks the accounts list: at least one entry; each has
// ak, sk and buckets; every bucket name can be a directory name, since
// each bucket's results go into a directory named after it; and no bucket
// is listed twice, since the results of two accounts would then be mixed
// in one directory.
func validateAccounts(accounts []Account) error {
	if len(accounts) == 0 {
		return fmt.Errorf("accounts must have at least one entry")
	}
	seen := make(map[string]bool)
	for i, a := range accounts {
		if a.AK == "" || a.SK == "" || len(a.Buckets) == 0 {
			return fmt.Errorf("accounts[%d]: ak, sk and buckets are required", i)
		}
		for _, bkt := range a.Buckets {
			if bkt == "" || bkt == "." || bkt == ".." || strings.ContainsAny(bkt, `/\`) {
				return fmt.Errorf("accounts: bucket %q cannot be used as a directory name", bkt)
			}
			if seen[bkt] {
				return fmt.Errorf("accounts: bucket %q is listed more than once", bkt)
			}
			seen[bkt] = true
		}
	}
	return nil
}

// forBucket returns the Config to process bucket with: a copy whose AK and
// SK are those of the account bucket is listed in and whose BackupBucket is
// its entry of backup_buckets. Everything else is as in cfg.
func (cfg *Config) forBucket(bucket string) *Config {
	bcfg := *cfg
	bcfg.BackupBucket = cfg.BackupBuckets[bucket]
	for _, a := range cfg.Accounts {
		for _, b := range a.Buckets {
			if b == bucket {
				bcfg.AK, bcfg.SK = a.AK, a.SK
			}
		}
	}
	return &bcfg
}

// checkBackupBuckets checks backup_buckets for the buckets of accounts: two
// of them must not share a backup bucket, and a backup bucket must not be
// one of the accounts' buckets — relayed under their own names, the objects
// would overwrite each other or the source. An entry with an empty value or
// with a source outside accounts is skipped: nothing is ever relayed from it.
func (cfg *Config) checkBackupBuckets() error {
	accountBuckets := make(map[string]bool)
	for _, a := range cfg.Accounts {
		for _, b := range a.Buckets {
			accountBuckets[b] = true
		}
	}
	sources := make([]string, 0, len(cfg.BackupBuckets))
	for src := range cfg.BackupBuckets {
		sources = append(sources, src)
	}
	sort.Strings(sources)
	// seen holds each backup bucket met so far, with the source bucket
	// mapped to it.
	seen := make(map[string]string, len(sources))
	for _, src := range sources {
		dst := cfg.BackupBuckets[src]
		if dst == "" || !accountBuckets[src] {
			continue
		}
		if accountBuckets[dst] {
			return fmt.Errorf("backup_buckets: bucket %q backs up into %q, which is one of the buckets of accounts", src, dst)
		}
		if first, ok := seen[dst]; ok {
			return fmt.Errorf("backup_buckets: buckets %q and %q both back up into %q", first, src, dst)
		}
		seen[dst] = src
	}
	return nil
}

// buckets lists the buckets to process, in the order of the config; a
// non-empty only selects just that one, which has to be listed in the
// config.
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
