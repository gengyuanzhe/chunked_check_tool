package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/minio/minio-go/v7"
)

// kindPost is a POST upload. Neither SDK sends one: each signs the
// upload's policy and gives the bucket's address and the form's fields,
// and postForm makes the form and sends it.
var kindPost = kind{name: "post", header: http.MethodPost, post: true}

// taggingField is the name of the form field that carries the tags of a
// POST upload. The policy holds a condition of the same name, which the
// storage checks the field against.
const taggingField = "tagging"

// postPolicyExpires is how long after it is signed that the policy of a
// POST upload stays valid. It is the default of the AWS SDK for Go.
const postPolicyExpires = 15 * time.Minute

// post signs a POST upload with the AWS SDK for Go and sends it. The SDK
// writes the tags into the policy when they come as a condition. The
// form's tagging field is left to the caller, so it is added here.
func (u *awsUploader) post(ctx context.Context, endpoint, bucket, key string, body []byte, tagging string) (string, string, error) {
	var options []func(*s3.PresignPostOptions)
	if tagging != "" {
		options = append(options, func(o *s3.PresignPostOptions) {
			o.Conditions = []any{map[string]string{taggingField: tagging}}
		})
	}
	signed, err := s3.NewPresignClient(u.client(endpoint)).PresignPostObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	}, options...)
	if err != nil {
		return "", "", err
	}
	if tagging != "" {
		signed.Values[taggingField] = tagging
	}
	return postForm(ctx, u.wire, signed.URL, signed.Values, key, body)
}

// minioPost signs a POST upload with minio-go and sends it. minio-go
// writes the tags into the policy and into the form's tagging field both.
func minioPost(ctx context.Context, c *minio.Client, w *wire, bucket, key string, body []byte, tagging string) (string, string, error) {
	policy := minio.NewPostPolicy()
	if err := policy.SetBucket(bucket); err != nil {
		return "", "", err
	}
	if err := policy.SetKey(key); err != nil {
		return "", "", err
	}
	if err := policy.SetExpires(time.Now().UTC().Add(postPolicyExpires)); err != nil {
		return "", "", err
	}
	if tagging != "" {
		if err := policy.SetTagging(tagging); err != nil {
			// The XML is the tool's own and well-formed, so what minio-go
			// refuses is a tag that breaks the rules of AWS tags. Its
			// message blames the XML, so the rules are named here first.
			return "", "", fmt.Errorf("minio-go does not take the tags of the tagging config. By the rules of AWS tags, "+
				"which minio-go applies: a tag's name is not empty; a name and a value hold letters, digits, spaces "+
				"and \"+ - = . _ : / @\" only; a name is at most 128 characters and a value at most 256; "+
				"there are at most 10 tags. minio-go's own message: %w", err)
		}
	}
	bucketURL, fields, err := c.PresignedPostPolicy(ctx, policy)
	if err != nil {
		return "", "", err
	}
	return postForm(ctx, w, bucketURL.String(), fields, key, body)
}

// postForm sends body as the object key in a POST upload to bucketURL,
// the bucket's address. fields are the form's fields, in whatever order
// they come: the order of a form's fields is not prescribed. What is
// prescribed is that the content comes as the form's last field, file. The
// request is sent once, on the scheme the storage is reached by.
//
// It returns the ETag of the storage's answer when it has one, and what
// marks the request as it went out: POST when it was a POST of a form,
// else its method and Content-Type. An answer that is not a success is an
// error naming its status and the start of its body, on one line.
func postForm(ctx context.Context, w *wire, bucketURL string, fields map[string]string, key string, body []byte) (etag, wentOutAs string, err error) {
	var form bytes.Buffer
	writer := multipart.NewWriter(&form)
	for name, value := range fields {
		if err := writer.WriteField(name, value); err != nil {
			return "", "", err
		}
	}
	file, err := writer.CreateFormFile("file", path.Base(key))
	if err != nil {
		return "", "", err
	}
	if _, err := file.Write(body); err != nil {
		return "", "", err
	}
	if err := writer.Close(); err != nil {
		return "", "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, bucketURL, &form)
	if err != nil {
		return "", "", err
	}
	req.Header.Set("Content-Type", writer.FormDataContentType())
	// The request goes through the transport and not through an
	// http.Client, which would follow a redirect and send the form again.
	resp, err := w.RoundTrip(req)
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()

	wentOutAs = w.method + " of " + w.contentType
	if w.method == http.MethodPost && strings.HasPrefix(w.contentType, "multipart/form-data") {
		wentOutAs = http.MethodPost
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		answer, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		// The rest of the answer is read too. Left unread, it would be
		// taken for a stray answer when the connection carries the next
		// request.
		_, _ = io.Copy(io.Discard, resp.Body)
		// The answer goes on the report line on one line, with its white
		// space collapsed: a line of the report starts with the time, and
		// a second line would not.
		status := resp.Status
		if text := strings.Join(strings.Fields(string(answer)), " "); text != "" {
			status += ": " + text
		}
		return "", wentOutAs, errors.New(status)
	}
	// The answer is read to its end, so that the connection can carry the
	// next request.
	_, _ = io.Copy(io.Discard, resp.Body)
	return trimETag(resp.Header.Get("ETag")), wentOutAs, nil
}
