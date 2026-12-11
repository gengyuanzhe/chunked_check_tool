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

// storageFromEnv names the storage the real-storage tests run against. It
// skips the test unless S3_ENDPOINT is set. S3_SCHEME (http by default),
// S3_AK, S3_SK and S3_BUCKET (uploader-test by default) complete it.
func storageFromEnv(t *testing.T) (endpoint, scheme, bucket, ak, sk string) {
	t.Helper()
	endpoint = os.Getenv("S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("S3_ENDPOINT is not set")
	}
	scheme = os.Getenv("S3_SCHEME")
	if scheme == "" {
		scheme = "http"
	}
	bucket = os.Getenv("S3_BUCKET")
	if bucket == "" {
		bucket = "uploader-test"
	}
	return endpoint, scheme, bucket, os.Getenv("S3_AK"), os.Getenv("S3_SK")
}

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
// It is skipped unless S3_ENDPOINT is set:
//
//	go test -exec "env S3_ENDPOINT=127.0.0.1:9110 S3_AK=minioadmin S3_SK=minioadmin123" . -run TestUploadsAreAcceptedByARealStorage -v
func TestUploadsAreAcceptedByARealStorage(t *testing.T) {
	endpoint, scheme, bucket, ak, sk := storageFromEnv(t)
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

// TestTagsOfAPostUploadAreStored runs against the storage named by the
// environment, as TestUploadsAreAcceptedByARealStorage does. It uploads one
// object in each POST way with tags, then reads the tags back. A storage
// that checks the policy of a POST upload, as minio does, takes an upload
// only when the policy and its signature cover the tags, so the tags being
// there shows that each SDK signed a POST upload with tags that holds.
//
//	go test -exec "env S3_ENDPOINT=127.0.0.1:9110 S3_AK=minioadmin S3_SK=minioadmin123" . -run TestTagsOfAPostUploadAreStored -v
func TestTagsOfAPostUploadAreStored(t *testing.T) {
	endpoint, scheme, bucket, ak, sk := storageFromEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	reader := &awsUploader{wire: newWire(scheme), ak: ak, sk: sk}
	// A bucket that is already there is left as it is.
	_, _ = reader.client(endpoint).CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})

	tags := map[string]string{"owner": "uploader-test", "purpose": "post test"}
	cfg := &Config{
		Endpoints: []string{endpoint}, Scheme: scheme, AK: ak, SK: sk,
		Prefix: "aws-chunked-uploader-test-tagged/", ObjectSize: 200 * 1024, Count: 1,
		ways:       []way{{sdk: "aws", kind: kindPost}, {sdk: "minio", kind: kindPost}},
		taggingXML: taggingXML(tags),
	}
	tool, err := newTool(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	if failed := run(ctx, cfg, bucket, tool, logLines(&lines)); failed > 0 {
		t.Fatalf("%d uploads failed:\n%s", failed, strings.Join(lines, "\n"))
	}

	for _, w := range cfg.uploadWays() {
		t.Run(w.sdk, func(t *testing.T) {
			out, err := reader.client(endpoint).GetObjectTagging(ctx, &s3.GetObjectTaggingInput{
				Bucket: aws.String(bucket), Key: aws.String(objectKey(cfg.Prefix, w, 0)),
			})
			if err != nil {
				t.Fatalf("read the tags back: %v", err)
			}
			got := map[string]string{}
			for _, tag := range out.TagSet {
				got[aws.ToString(tag.Key)] = aws.ToString(tag.Value)
			}
			if len(got) != len(tags) {
				t.Fatalf("the object's tags are %v, want %v", got, tags)
			}
			for name, value := range tags {
				if got[name] != value {
					t.Errorf("the object's tag %s is %q, want %q; its tags are %v", name, got[name], value, got)
				}
			}
		})
	}
}
