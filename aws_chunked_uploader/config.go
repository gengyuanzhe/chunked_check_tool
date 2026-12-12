package main

import (
	"encoding/xml"
	"fmt"
	"maps"
	"os"
	"slices"
	"strconv"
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
	// Ways names the combinations to upload, each as the SDK and the kind
	// of upload, like minio/signed. Left out, every combination is
	// uploaded.
	Ways []string `yaml:"ways"`
	// ContentBytes names the bytes an object's content is made of, each
	// as the character itself or as 0x and two hex digits. Left out, the
	// content cycles through all byte values.
	ContentBytes []string `yaml:"content_bytes"`
	// Tagging names the tags of a POST upload, each by its name and
	// value. Left out, a POST upload carries no tag.
	Tagging map[string]string `yaml:"tagging"`

	// ways is Ways as the combinations themselves.
	ways []way
	// bodyBytes is ContentBytes as the bytes themselves.
	bodyBytes []byte
	// taggingXML is Tagging as the XML of a POST upload's tagging field.
	taggingXML string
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
	for _, name := range cfg.Ways {
		w, _ := wayByName(name)
		cfg.ways = append(cfg.ways, w)
	}
	for _, entry := range cfg.ContentBytes {
		b, err := parseContentByte(entry)
		if err != nil {
			return nil, fmt.Errorf("content_bytes: %w", err)
		}
		cfg.bodyBytes = append(cfg.bodyBytes, b)
	}
	cfg.taggingXML = taggingXML(cfg.Tagging)
	return cfg, nil
}

// xmlTagging and xmlTag are a tag set as the tagging field of a POST
// upload carries it.
type xmlTagging struct {
	XMLName xml.Name `xml:"Tagging"`
	TagSet  []xmlTag `xml:"TagSet>Tag"`
}

type xmlTag struct {
	Key   string `xml:"Key"`
	Value string `xml:"Value"`
}

// taggingXML is tags as the tagging field of a POST upload carries them: a
// Tag for each, in whatever order they come. It is empty when there is no
// tag.
func taggingXML(tags map[string]string) string {
	if len(tags) == 0 {
		return ""
	}
	set := xmlTagging{}
	for name, value := range tags {
		set.TagSet = append(set.TagSet, xmlTag{Key: name, Value: value})
	}
	// Strings in a fixed structure: xml.Marshal cannot fail on them.
	b, _ := xml.Marshal(set)
	return string(b)
}

// parseContentByte reads one entry of content_bytes: a byte written as
// 0x and two hex digits, or one byte written as itself. A character such
// as 中 takes more than one byte in the file, so it cannot be an entry.
func parseContentByte(s string) (byte, error) {
	if len(s) == 1 {
		return s[0], nil
	}
	if len(s) > 2 && (s[:2] == "0x" || s[:2] == "0X") {
		if len(s) == 4 {
			if v, err := strconv.ParseUint(s[2:], 16, 8); err == nil {
				return byte(v), nil
			}
		}
	} else if len(s) > 1 {
		// The error names the bytes as the entries that upload them.
		entries := make([]string, len(s))
		for i := range entries {
			entries[i] = fmt.Sprintf("0x%02x", s[i])
		}
		return 0, fmt.Errorf("%q is %d bytes, and an entry is one byte: write its bytes as %s", s, len(s), strings.Join(entries, ", "))
	}
	return 0, fmt.Errorf("%q is not one byte: write the character itself, or 0x and two hex digits", s)
}

// shownContentByte is an entry of content_bytes as the config echo shows
// it: as it was written, unless it holds a character that would not show
// on a line of its own, such as a line break or a space. Such an entry is
// shown in quotes, as "\r" is, so that the line stays one line.
func shownContentByte(entry string) string {
	for i := 0; i < len(entry); i++ {
		if entry[i] < 0x21 || entry[i] > 0x7e {
			return strconv.Quote(entry)
		}
	}
	return entry
}

// shownTag is a tag as the config echo shows it, as name=value. A tag that
// would not read back as one tag is shown in quotes: one holding a comma,
// which separates the tags in the echo, or a character that would not show
// on a line of its own, such as a line break or a line separator that some
// viewers of logs show as one. A space stays as it is: it shows.
func shownTag(name, value string) string {
	s := name + "=" + value
	ambiguous := strings.IndexFunc(s, func(r rune) bool {
		return r < 0x20 || r == 0x7f || r == ',' || r == 0x85 || r == 0x2028 || r == 0x2029
	}) >= 0
	if ambiguous {
		return strconv.Quote(s)
	}
	return s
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
	for _, name := range cfg.Ways {
		if _, ok := wayByName(name); !ok {
			return fmt.Errorf("ways: %q is not a combination the tool uploads; the combinations are %s",
				name, strings.Join(wayNames(ways), ", "))
		}
	}
	return nil
}

// uploadWays returns the combinations to upload, in the order the config
// names them. That is every combination when it names none.
func (cfg *Config) uploadWays() []way {
	if len(cfg.ways) > 0 {
		return cfg.ways
	}
	return ways
}

// configLines describes a run's settings, one setting to a line. The
// secret key is left out and the access key is shown by its two ends only.
func configLines(cfg *Config) []string {
	named := strings.Join(cfg.Ways, ", ")
	if named == "" {
		named = "every combination"
	}
	shown := make([]string, len(cfg.ContentBytes))
	for i, entry := range cfg.ContentBytes {
		shown[i] = shownContentByte(entry)
	}
	content := strings.Join(shown, ", ")
	if content == "" {
		content = "all byte values"
	}
	names := slices.Sorted(maps.Keys(cfg.Tagging))
	shownTags := make([]string, len(names))
	for i, name := range names {
		shownTags[i] = shownTag(name, cfg.Tagging[name])
	}
	tags := strings.Join(shownTags, ", ")
	if tags == "" {
		tags = "none"
	}
	return []string{
		fmt.Sprintf("endpoints: %s", strings.Join(cfg.Endpoints, ", ")),
		"scheme: " + cfg.Scheme,
		"ak: " + maskKey(cfg.AK) + "  sk: ***",
		"prefix: " + cfg.Prefix,
		fmt.Sprintf("object_size: %d", cfg.ObjectSize),
		fmt.Sprintf("count: %d", cfg.Count),
		"ways: " + named,
		"content_bytes: " + content,
		"tagging: " + tags,
	}
}

func maskKey(ak string) string {
	if len(ak) <= 4 {
		return "***"
	}
	return ak[:2] + "***" + ak[len(ak)-2:]
}
