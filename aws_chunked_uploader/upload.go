package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscreds "github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/minio/minio-go/v7"
	miniocreds "github.com/minio/minio-go/v7/pkg/credentials"
)

// kind is one way of putting an object on the wire:
//
//   - unsigned-trailer, STREAMING-UNSIGNED-PAYLOAD-TRAILER: a PUT whose
//     body is chunks of <size>\r\n<data>\r\n, then the checksum;
//   - signed, STREAMING-AWS4-HMAC-SHA256-PAYLOAD: a PUT whose body is chunks
//     of <size>;chunk-signature=<signature>\r\n<data>\r\n;
//   - signed-trailer, STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER: the same
//     chunks, then the checksum and its signature;
//   - post: a POST to the bucket's address whose body is a form, the object
//     being its last field, file. It has no x-amz-content-sha256 header.
type kind struct {
	name string // in the object's name and in the report
	// header marks a request as being of this kind: the value of its
	// x-amz-content-sha256 header, or, for post, its method.
	header  string
	signed  bool // every chunk carries a signature
	trailer bool // a checksum follows the last chunk
	post    bool // the object goes in a form that is posted to the bucket
}

var (
	kindUnsignedTrailer = kind{name: "unsigned-trailer", header: "STREAMING-UNSIGNED-PAYLOAD-TRAILER", trailer: true}
	kindSigned          = kind{name: "signed", header: "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", signed: true}
	kindSignedTrailer   = kind{name: "signed-trailer", header: "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER", signed: true, trailer: true}
)

// way is one SDK uploading with one kind. These are all the ways there
// are. In a PUT, the AWS SDK for Go sends only the unsigned kind: it has
// no code that signs chunks. minio-go sends all three. Both sign a POST
// upload, which the tool then sends itself.
var ways = []way{
	{sdk: "aws", kind: kindUnsignedTrailer},
	{sdk: "minio", kind: kindUnsignedTrailer},
	{sdk: "minio", kind: kindSigned},
	{sdk: "minio", kind: kindSignedTrailer},
	{sdk: "aws", kind: kindPost},
	{sdk: "minio", kind: kindPost},
}

type way struct {
	sdk  string
	kind kind
}

// name is the combination as the config names it: the SDK, a slash, the kind.
func (w way) name() string {
	return w.sdk + "/" + w.kind.name
}

func wayByName(name string) (way, bool) {
	for _, w := range ways {
		if w.name() == name {
			return w, true
		}
	}
	return way{}, false
}

func wayNames(ws []way) []string {
	names := make([]string, len(ws))
	for i, w := range ws {
		names[i] = w.name()
	}
	return names
}

// objectKey is the name of object idx of a way: the prefix, then the SDK,
// the kind and the number as one name, joined by underscores, like
// prefix/minio_signed-trailer_000001. The SDK is part of the name because
// two ways share the kind unsigned-trailer.
func objectKey(prefix string, w way, idx int) string {
	return fmt.Sprintf("%s%s_%s_%06d", prefix, w.sdk, w.kind.name, idx)
}

// sdkUploader is what one SDK does for the tool: it uploads one object
// in one kind and tells which kind went out. tagging is the tags of a
// POST upload as the XML of its tagging field, empty when there are none;
// the other kinds leave them out.
type sdkUploader interface {
	// upload sends body as the object key. It returns the ETag the storage
	// gave the object, and what marks the request as of its kind as it went
	// out: the x-amz-content-sha256 of a PUT, or the method POST.
	upload(ctx context.Context, endpoint, bucket, key string, body []byte, k kind, tagging string) (etag, wentOutAs string, err error)
}

// wayUploader uploads one object in one way. run works with it; tool is
// the real one and tests have their own.
type wayUploader interface {
	upload(ctx context.Context, endpoint, bucket, key string, body []byte, w way, tagging string) (etag, wentOutAs string, err error)
}

// newUploader builds the uploader of one SDK. scheme is the one the
// storage is reached by.
func newUploader(sdk, scheme, ak, sk string) (sdkUploader, error) {
	switch sdk {
	case "aws":
		return &awsUploader{wire: newWire(scheme), ak: ak, sk: sk}, nil
	case "minio":
		return &minioUploader{wire: newWire(scheme), ak: ak, sk: sk, clients: map[string]*minio.Client{}}, nil
	}
	return nil, fmt.Errorf("%q is not an SDK the tool can upload with", sdk)
}

// tool is every SDK behind one wayUploader.
type tool struct {
	sdks map[string]sdkUploader
}

func newTool(cfg *Config) (*tool, error) {
	t := &tool{sdks: map[string]sdkUploader{}}
	for _, sdk := range []string{"aws", "minio"} {
		up, err := newUploader(sdk, cfg.Scheme, cfg.AK, cfg.SK)
		if err != nil {
			return nil, err
		}
		t.sdks[sdk] = up
	}
	return t, nil
}

func (t *tool) upload(ctx context.Context, endpoint, bucket, key string, body []byte, w way, tagging string) (string, string, error) {
	return t.sdks[w.sdk].upload(ctx, endpoint, bucket, key, body, w.kind, tagging)
}

// run uploads cfg.Count objects for each combination the config names, one
// upload at a time, and reports each upload through report. An object goes
// to each node in turn. An upload that fails, or that goes out as another
// kind than its way, is reported as failed and the run goes on. The number
// of failed uploads is returned. A POST upload carries the tags of the
// config; an upload's line names its ETag when the storage gave one.
func run(ctx context.Context, cfg *Config, bucket string, up wayUploader, report func(format string, args ...any)) int {
	named := cfg.uploadWays()
	body := content(cfg.ObjectSize, cfg.bodyBytes)
	uploaded := make([]int, len(named))
	failed := make([]int, len(named))
	n := 0
	for i := 0; i < cfg.Count; i++ {
		for j, w := range named {
			key := objectKey(cfg.Prefix, w, i)
			etag, wentOutAs, err := up.upload(ctx, cfg.Endpoints[n%len(cfg.Endpoints)], bucket, key, body, w, cfg.taggingXML)
			n++
			switch {
			case err != nil:
				failed[j]++
				report("FAIL %s: %v", key, err)
			case wentOutAs != w.kind.header:
				failed[j]++
				report("FAIL %s: the request went out as %s, not as %s", key, wentOutAs, w.kind.header)
			case etag == "":
				uploaded[j]++
				report("ok %s", key)
			default:
				uploaded[j]++
				report("ok %s etag=%s", key, etag)
			}
		}
	}
	totalFailed := 0
	for j, w := range named {
		totalFailed += failed[j]
		report("summary: %s/%s uploaded=%d failed=%d", w.sdk, w.kind.name, uploaded[j], failed[j])
	}
	report("summary: %d uploaded, %d failed", n-totalFailed, totalFailed)
	return totalFailed
}

// content is the content of every object: size bytes that repeat bs. With
// no bs it cycles through all byte values.
func content(size int64, bs []byte) []byte {
	b := make([]byte, size)
	for i := range b {
		if len(bs) == 0 {
			b[i] = byte(i * 7)
		} else {
			b[i] = bs[i%len(bs)]
		}
	}
	return b
}

// wire carries the requests of an SDK to the storage. An SDK picks the
// kind of upload by the scheme of its endpoint: minio-go signs its chunks
// for an http endpoint and does not for an https one, and the AWS SDK
// sends its only chunked kind to an https endpoint alone. So an uploader
// tells its SDK the scheme its kind needs, and wire sends the request on
// the scheme the storage is reached by, as the SDK built it.
//
// wire also keeps what marks the last request it carried: the
// x-amz-content-sha256 header, which says which chunked kind really went
// out, and its method and Content-Type, which say whether a POST upload
// went out as a form.
type wire struct {
	scheme      string
	transport   *http.Transport
	header      string
	method      string
	contentType string
}

func newWire(scheme string) *wire {
	return &wire{
		scheme: scheme,
		transport: &http.Transport{
			DialContext:           (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
			TLSHandshakeTimeout:   10 * time.Second,
			ResponseHeaderTimeout: 30 * time.Second,
			TLSClientConfig:       &tls.Config{InsecureSkipVerify: true},
		},
	}
}

func (w *wire) RoundTrip(req *http.Request) (*http.Response, error) {
	w.header = req.Header.Get("X-Amz-Content-Sha256")
	w.method = req.Method
	w.contentType = req.Header.Get("Content-Type")
	if req.URL.Scheme == w.scheme {
		return w.transport.RoundTrip(req)
	}
	sent := req.Clone(req.Context())
	sent.URL.Scheme = w.scheme
	return w.transport.RoundTrip(sent)
}

// awsUploader uploads with the AWS SDK for Go.
type awsUploader struct {
	wire    *wire
	ak, sk  string
	clients map[string]*s3.Client
}

func (u *awsUploader) client(endpoint string) *s3.Client {
	if c, ok := u.clients[endpoint]; ok {
		return c
	}
	c := s3.New(s3.Options{
		Region: "us-east-1",
		// https, because the SDK sends its chunked kind to an https
		// endpoint only; a plain http endpoint gets a plain PUT, or an
		// error when the body cannot be read a second time.
		BaseEndpoint: aws.String("https://" + endpoint),
		UsePathStyle: true,
		Credentials:  awscreds.NewStaticCredentialsProvider(u.ak, u.sk, ""),
		HTTPClient:   &http.Client{Transport: u.wire},
		// An upload the storage does not take is reported, not tried
		// again.
		Retryer: aws.NopRetryer{},
	})
	if u.clients == nil {
		u.clients = map[string]*s3.Client{}
	}
	u.clients[endpoint] = c
	return c
}

func (u *awsUploader) upload(ctx context.Context, endpoint, bucket, key string, body []byte, k kind, tagging string) (string, string, error) {
	if k.post {
		return u.post(ctx, endpoint, bucket, key, body, tagging)
	}
	if k.header != kindUnsignedTrailer.header {
		return "", "", fmt.Errorf("the AWS SDK for Go does not send uploads of kind %s", k.header)
	}
	out, err := u.client(endpoint).PutObject(ctx, &s3.PutObjectInput{
		Bucket:            aws.String(bucket),
		Key:               aws.String(key),
		Body:              bytes.NewReader(body),
		ContentLength:     aws.Int64(int64(len(body))),
		ChecksumAlgorithm: types.ChecksumAlgorithmSha256,
	})
	if err != nil {
		return "", u.wire.header, err
	}
	return trimETag(aws.ToString(out.ETag)), u.wire.header, nil
}

// minioUploader uploads with minio-go.
type minioUploader struct {
	wire    *wire
	ak, sk  string
	clients map[string]*minio.Client // by endpoint and kind
}

func (u *minioUploader) client(endpoint string, k kind) (*minio.Client, error) {
	id := endpoint + "/" + k.name
	if c, ok := u.clients[id]; ok {
		return c, nil
	}
	c, err := minio.New(endpoint, &minio.Options{
		Creds:           miniocreds.NewStaticV4(u.ak, u.sk, ""),
		Region:          "us-east-1",
		BucketLookup:    minio.BucketLookupPath,
		Transport:       u.wire,
		TrailingHeaders: k.trailer,
		// minio-go signs its chunks for an http endpoint and leaves them
		// unsigned for an https one.
		Secure: !k.signed,
		// One try: an upload the storage does not take is reported, not
		// tried again.
		MaxRetries: 1,
	})
	if err != nil {
		return nil, err
	}
	u.clients[id] = c
	return c, nil
}

func (u *minioUploader) upload(ctx context.Context, endpoint, bucket, key string, body []byte, k kind, tagging string) (string, string, error) {
	c, err := u.client(endpoint, k)
	if err != nil {
		return "", "", err
	}
	if k.post {
		return minioPost(ctx, c, u.wire, bucket, key, body, tagging)
	}
	opts := minio.PutObjectOptions{DisableMultipart: true}
	if k.trailer {
		// A checksum is what makes minio-go add a trailer.
		opts.Checksum = minio.ChecksumSHA256
	}
	info, err := c.PutObject(ctx, bucket, key, bytes.NewReader(body), int64(len(body)), opts)
	if err != nil {
		return "", u.wire.header, err
	}
	return trimETag(info.ETag), u.wire.header, nil
}

func trimETag(etag string) string {
	return strings.Trim(etag, `"`)
}

var (
	_ wayUploader = (*tool)(nil)
	_ sdkUploader = (*awsUploader)(nil)
	_ sdkUploader = (*minioUploader)(nil)
)
