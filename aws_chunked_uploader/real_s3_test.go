package main

import (
	"bytes"
	"context"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// TestUploadsAreAcceptedByARealStorage runs the tool against a storage
// named by the environment, then reads every object back. A storage that
// checks what an upload carries, as minio does, takes an upload only when
// its signatures and its checksum are right; a storage that reads the
// encoding keeps the content and drops the encoding. So on such a storage
// every upload succeeding and every object reading back as its content
// shows that what went out was a valid upload of its kind.
//
// The storage of this repository keeps the encoding instead, so on it the
// objects do not read back as their content: this test is not for it.
//
// It is skipped unless S3_ENDPOINT is set. S3_SCHEME (http by default),
// S3_AK, S3_SK and S3_BUCKET (uploader-test by default) complete it:
//
//	go test -exec "env S3_ENDPOINT=127.0.0.1:9110 S3_AK=minioadmin S3_SK=minioadmin123" . -run TestUploadsAreAcceptedByARealStorage -v
func TestUploadsAreAcceptedByARealStorage(t *testing.T) {
	endpoint := os.Getenv("S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("S3_ENDPOINT is not set")
	}
	scheme := os.Getenv("S3_SCHEME")
	if scheme == "" {
		scheme = "http"
	}
	bucket := os.Getenv("S3_BUCKET")
	if bucket == "" {
		bucket = "uploader-test"
	}
	ak, sk := os.Getenv("S3_AK"), os.Getenv("S3_SK")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	reader := &awsUploader{wire: newWire(scheme), ak: ak, sk: sk}
	// A bucket that is already there is left as it is.
	_, _ = reader.client(endpoint).CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})

	cfg := &Config{
		Endpoints: []string{endpoint}, Scheme: scheme, AK: ak, SK: sk,
		Prefix: "aws-chunked-uploader-test/", ObjectSize: 200 * 1024, Count: 1,
	}
	tool, err := newTool(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	if failed := run(ctx, cfg, bucket, tool, logLines(&lines)); failed > 0 {
		t.Fatalf("%d uploads failed:\n%s", failed, strings.Join(lines, "\n"))
	}

	want := content(cfg.ObjectSize, cfg.bodyBytes)
	for _, w := range ways {
		t.Run(w.sdk+"/"+w.kind.name, func(t *testing.T) {
			out, err := reader.client(endpoint).GetObject(ctx, &s3.GetObjectInput{
				Bucket: aws.String(bucket), Key: aws.String(objectKey(cfg.Prefix, w, 0)),
			})
			if err != nil {
				t.Fatalf("read the object back: %v", err)
			}
			got, err := io.ReadAll(out.Body)
			out.Body.Close()
			if err != nil {
				t.Fatalf("read the object's body: %v", err)
			}
			if !bytes.Equal(got, want) {
				t.Errorf("the object reads back as %d bytes that are not its %d bytes of content", len(got), len(want))
			}
		})
	}
}
