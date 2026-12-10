package main

import (
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

// Config is what the config file holds.
type Config struct {
	// Endpoints are the storage's nodes, each as ip:port.
	Endpoints []string `yaml:"endpoints"`
	// Scheme is how the nodes are reached on the wire: http or https.
	Scheme string `yaml:"scheme"`
	AK     string `yaml:"ak"`
	SK     string `yaml:"sk"`
	// Prefix opens the name of every object the tool writes. It ends with
	// a slash, so that it is a directory of its own.
	Prefix string `yaml:"prefix"`
	// ObjectSize is the size of an object's content in bytes, before the
	// upload adds its encoding to it.
	ObjectSize int64 `yaml:"object_size"`
	// Count is how many objects are uploaded for each way of uploading.
	Count int `yaml:"count"`
}

const (
	defaultScheme     = "http"
	defaultPrefix     = "aws-chunked/"
	defaultObjectSize = 200 * 1024
	defaultCount      = 1
)

// LoadConfig reads the config file and fills in what it leaves out. It
// returns an error for a file it cannot read or that asks for something
// the tool cannot do.
func LoadConfig(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	cfg := &Config{
		Scheme:     defaultScheme,
		Prefix:     defaultPrefix,
		ObjectSize: defaultObjectSize,
		Count:      defaultCount,
	}
	if err := yaml.Unmarshal(raw, cfg); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if err := cfg.check(); err != nil {
		return nil, err
	}
	if cfg.Prefix != "" && !strings.HasSuffix(cfg.Prefix, "/") {
		cfg.Prefix += "/"
	}
	return cfg, nil
}

func (cfg *Config) check() error {
	if len(cfg.Endpoints) == 0 {
		return fmt.Errorf("endpoints must name at least one node")
	}
	for _, ep := range cfg.Endpoints {
		if strings.TrimSpace(ep) == "" {
			return fmt.Errorf("endpoints has an empty node")
		}
	}
	if cfg.Scheme != "http" && cfg.Scheme != "https" {
		return fmt.Errorf("scheme must be http or https, not %q", cfg.Scheme)
	}
	if cfg.AK == "" {
		return fmt.Errorf("ak must be set")
	}
	if cfg.SK == "" {
		return fmt.Errorf("sk must be set")
	}
	// An empty body is uploaded without the chunked encoding by both SDKs,
	// so it would not be any of the three kinds.
	if cfg.ObjectSize < 1 {
		return fmt.Errorf("object_size must be at least 1 byte, not %d", cfg.ObjectSize)
	}
	if cfg.Count < 1 {
		return fmt.Errorf("count must be at least 1, not %d", cfg.Count)
	}
	return nil
}

// configLines describes a run's settings, one setting to a line. The
// secret key is left out and the access key is shown by its two ends only.
func configLines(cfg *Config) []string {
	return []string{
		fmt.Sprintf("endpoints: %s", strings.Join(cfg.Endpoints, ", ")),
		"scheme: " + cfg.Scheme,
		"ak: " + maskKey(cfg.AK) + "  sk: ***",
		"prefix: " + cfg.Prefix,
		fmt.Sprintf("object_size: %d", cfg.ObjectSize),
		fmt.Sprintf("count: %d", cfg.Count),
	}
}

func maskKey(ak string) string {
	if len(ak) <= 4 {
		return "***"
	}
	return ak[:2] + "***" + ak[len(ak)-2:]
}
