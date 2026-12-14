// Package s3client wraps aws-sdk-go-v2 S3 access for din: blob PutObject for
// split externalization and ListObjectsV2 for lake backfill discovery. It
// implements objstore.Store and split.ObjectStore.
package s3client

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"github.com/DIMO-Network/din/internal/objstore"
	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// putObjectTimeout bounds a single blob externalization on the ingest hot path,
// so a stalled S3 endpoint degrades to a fast error (and WAL redelivery) instead
// of pinning the request goroutine on an established-but-hung connection past the
// SDK's generous defaults. Retries are bounded by maxRetryAttempts.
const (
	putObjectTimeout = 30 * time.Second
	// deleteBatchSize is the S3 DeleteObjects per-request key limit.
	deleteBatchSize  = 1000
	maxRetryAttempts = 3
)

// Config holds the S3 connection settings.
type Config struct {
	// Bucket is the bucket all client operations target.
	Bucket string
	// Region is the AWS region; empty falls back to the default chain.
	Region string
	// AccessKeyID and SecretAccessKey configure static credentials; leave
	// both empty to use the default AWS credential chain.
	AccessKeyID     string
	SecretAccessKey string
	// Endpoint overrides the S3 endpoint (MinIO, localstack); when set,
	// path-style addressing is enabled.
	Endpoint string
	// KMSKeyID, when set, makes every PutObject request S3 SSE-KMS with this
	// customer-managed key (CloudTrail audited) and enables an S3 Bucket Key to
	// cut KMS request volume. Empty leaves the bucket default (SSE-S3) in place.
	KMSKeyID string
}

// ObjectInfo describes a listed object. Alias of objstore.ObjectInfo so
// s3client and fsstore satisfy one objstore.Store interface.
type ObjectInfo = objstore.ObjectInfo

// api is the subset of the AWS S3 client the wrapper uses.
type api interface {
	PutObject(ctx context.Context, in *s3.PutObjectInput, opts ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, opts ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
	DeleteObjects(ctx context.Context, in *s3.DeleteObjectsInput, opts ...func(*s3.Options)) (*s3.DeleteObjectsOutput, error)
}

// Client is a bucket-bound S3 wrapper.
type Client struct {
	s3       api
	bucket   string
	kmsKeyID string
}

// New builds a Client from cfg, loading the AWS config chain.
func New(ctx context.Context, cfg Config) (*Client, error) {
	if cfg.Bucket == "" {
		return nil, fmt.Errorf("s3 bucket is required")
	}

	var opts []func(*awsconfig.LoadOptions) error
	if cfg.Region != "" {
		opts = append(opts, awsconfig.WithRegion(cfg.Region))
	}
	if cfg.AccessKeyID != "" && cfg.SecretAccessKey != "" {
		opts = append(opts, awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(cfg.AccessKeyID, cfg.SecretAccessKey, ""),
		))
	}
	// Make the retry contract explicit rather than relying on the SDK default.
	opts = append(opts, awsconfig.WithRetryMaxAttempts(maxRetryAttempts))

	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("loading AWS config: %w", err)
	}

	s3Client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if cfg.Endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.Endpoint)
			o.UsePathStyle = true
		}
	})

	return &Client{s3: s3Client, bucket: cfg.Bucket, kmsKeyID: cfg.KMSKeyID}, nil
}

// PutObject uploads body under key. Implements split.ObjectStore.
func (c *Client) PutObject(ctx context.Context, key string, body []byte) error {
	// Bound the upload so a stalled S3 endpoint degrades to a fast error (and WAL
	// redelivery) instead of pinning the ingest request goroutine on a hung conn.
	ctx, cancel := context.WithTimeout(ctx, putObjectTimeout)
	defer cancel()
	in := &s3.PutObjectInput{
		Bucket:      aws.String(c.bucket),
		Key:         aws.String(key),
		Body:        bytes.NewReader(body),
		ContentType: aws.String("application/octet-stream"),
	}
	if c.kmsKeyID != "" {
		// SSE-KMS with a customer-managed key; the Bucket Key amortizes the KMS
		// GenerateDataKey call across many objects to cut request cost.
		in.ServerSideEncryption = types.ServerSideEncryptionAwsKms
		in.SSEKMSKeyId = aws.String(c.kmsKeyID)
		in.BucketKeyEnabled = aws.Bool(true)
	}
	_, err := c.s3.PutObject(ctx, in)
	if err != nil {
		return fmt.Errorf("put object %s/%s: %w", c.bucket, key, err)
	}
	return nil
}

// ListObjectsV2 lists all objects under prefix, following pagination.
func (c *Client) ListObjectsV2(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	var objects []ObjectInfo
	paginator := s3.NewListObjectsV2Paginator(c.s3, &s3.ListObjectsV2Input{
		Bucket: aws.String(c.bucket),
		Prefix: aws.String(prefix),
	})
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("listing objects under %s/%s: %w", c.bucket, prefix, err)
		}
		for _, obj := range page.Contents {
			objects = append(objects, ObjectInfo{
				Key:  aws.ToString(obj.Key),
				Size: aws.ToInt64(obj.Size),
			})
		}
	}
	return objects, nil
}

// DeleteObjects removes keys in batches of at most 1000 (the S3 limit). A
// missing key is not an error (S3 reports it as deleted). The first per-key
// error in a response is returned, wrapped.
func (c *Client) DeleteObjects(ctx context.Context, keys []string) error {
	for start := 0; start < len(keys); start += deleteBatchSize {
		end := min(start+deleteBatchSize, len(keys))
		ids := make([]types.ObjectIdentifier, 0, end-start)
		for _, k := range keys[start:end] {
			ids = append(ids, types.ObjectIdentifier{Key: aws.String(k)})
		}
		out, err := c.s3.DeleteObjects(ctx, &s3.DeleteObjectsInput{
			Bucket: aws.String(c.bucket),
			Delete: &types.Delete{Objects: ids, Quiet: aws.Bool(true)},
		})
		if err != nil {
			return fmt.Errorf("delete objects in %s: %w", c.bucket, err)
		}
		if len(out.Errors) > 0 {
			e := out.Errors[0]
			return fmt.Errorf("delete object %s/%s: %s: %s", c.bucket, aws.ToString(e.Key), aws.ToString(e.Code), aws.ToString(e.Message))
		}
	}
	return nil
}
