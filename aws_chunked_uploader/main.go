// aws_chunked_uploader uploads single-part objects to an S3 storage with
// the AWS SDK for Go and with minio-go, so that there are objects of each
// kind on the storage: PUTs whose body is encoded as aws-chunked defines,
// in three ways, and POSTs that carry the object in a form, with or
// without tags.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
)

func main() {
	log.SetFlags(log.LstdFlags)
	cfgPath := flag.String("c", "", "config file")
	bucket := flag.String("bkt", "", "bucket to upload into")
	flag.Parse()
	if *cfgPath == "" || *bucket == "" {
		flag.Usage()
		os.Exit(2)
	}
	cfg, err := LoadConfig(*cfgPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "load config:", err)
		os.Exit(2)
	}
	for _, line := range configLines(cfg) {
		log.Printf("config: %s", line)
	}
	log.Printf("config: bucket: %s", *bucket)

	tool, err := newTool(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if run(context.Background(), cfg, *bucket, tool, log.Printf) > 0 {
		os.Exit(1)
	}
}
