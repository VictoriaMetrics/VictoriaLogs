package apptest

import (
	"context"
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

const (
	RustfsRootUser     = "rustfsadmin"
	RustfsRootPassword = "rustfsadmin"
	RustfsBucket       = "vltest"
)

type Rustfs struct {
	process       *os.Process
	endpoint      string
	proxyEndpoint string
	proxy         *httptest.Server
	accessKeyFile string
	secretKeyFile string
}

func TryStartRustfs(t *testing.T, instance string) (*Rustfs, bool) {
	t.Helper()

	binary := "../../bin/rustfs"
	if _, err := os.Stat(binary); err != nil {
		return nil, false
	}

	tmpDir := t.TempDir()
	dataPath := filepath.Join(tmpDir, instance)
	if err := os.MkdirAll(dataPath, 0o755); err != nil {
		t.Fatalf("cannot create RustFS data directory %q: %v", dataPath, err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("cannot find free port for RustFS: %v", err)
	}
	addr := ln.Addr().String()
	ln.Close()

	cmd := exec.Command(binary)
	cmd.Env = append(os.Environ(),
		"RUSTFS_VOLUMES="+dataPath,
		"RUSTFS_ADDRESS="+addr,
		"RUSTFS_ACCESS_KEY="+RustfsRootUser,
		"RUSTFS_SECRET_KEY="+RustfsRootPassword,
		"RUSTFS_CONSOLE_ENABLE=false",
	)
	cmd.Stdout = os.Stderr
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("cannot start RustFS from %q: %v", binary, err)
	}

	r := &Rustfs{
		process:  cmd.Process,
		endpoint: "http://" + addr,
	}
	t.Cleanup(r.Stop)

	healthURL := r.endpoint + "/health/ready"
	httpClient := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(10 * time.Second)
	ready := false
	for time.Now().Before(deadline) {
		resp, err := httpClient.Get(healthURL)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				ready = true
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !ready {
		t.Fatalf("RustFS at %q didn't become ready in time", r.endpoint)
	}

	r.accessKeyFile = filepath.Join(tmpDir, instance+"-access-key")
	r.secretKeyFile = filepath.Join(tmpDir, instance+"-secret-key")
	if err := os.WriteFile(r.accessKeyFile, []byte(RustfsRootUser), 0o600); err != nil {
		t.Fatalf("cannot write RustFS access key file %q: %v", r.accessKeyFile, err)
	}
	if err := os.WriteFile(r.secretKeyFile, []byte(RustfsRootPassword), 0o600); err != nil {
		t.Fatalf("cannot write RustFS secret key file %q: %v", r.secretKeyFile, err)
	}

	r.mustCreateBucket(t)
	r.startLatencyProxy(t)

	return r, true
}

func (r *Rustfs) mustCreateBucket(t *testing.T) {
	t.Helper()

	client := s3.New(s3.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(r.endpoint),
		UsePathStyle: true,
		Credentials:  credentials.NewStaticCredentialsProvider(RustfsRootUser, RustfsRootPassword, ""),
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := client.CreateBucket(ctx, &s3.CreateBucketInput{
		Bucket: aws.String(RustfsBucket),
	}); err != nil {
		t.Fatalf("cannot create RustFS bucket %q: %v", RustfsBucket, err)
	}
}

// WaitForObject waits until the object with the given key appears in RustfsBucket.
func (r *Rustfs) WaitForObject(t *testing.T, key string) {
	t.Helper()

	client := s3.New(s3.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(r.endpoint),
		UsePathStyle: true,
		Credentials:  credentials.NewStaticCredentialsProvider(RustfsRootUser, RustfsRootPassword, ""),
	})
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := client.HeadObject(ctx, &s3.HeadObjectInput{
			Bucket: aws.String(RustfsBucket),
			Key:    aws.String(key),
		})
		cancel()
		if err == nil {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("object %q didn't appear in RustFS bucket %q in time", key, RustfsBucket)
}

// startLatencyProxy puts a proxy adding a delay to every request in front of RustFS
// if the RUSTFS_LATENCY env var is set to a duration such as 50ms.
//
// The delay is increased by a random value up to RUSTFS_LATENCY_JITTER fraction of it (0.5 by default).
func (r *Rustfs) startLatencyProxy(t *testing.T) {
	t.Helper()

	v := os.Getenv("RUSTFS_LATENCY")
	if v == "" {
		return
	}
	latency, err := time.ParseDuration(v)
	if err != nil {
		t.Fatalf("cannot parse RUSTFS_LATENCY=%q: %v", v, err)
	}
	jitter := 0.5
	if v := os.Getenv("RUSTFS_LATENCY_JITTER"); v != "" {
		if jitter, err = strconv.ParseFloat(v, 64); err != nil {
			t.Fatalf("cannot parse RUSTFS_LATENCY_JITTER=%q: %v", v, err)
		}
	}

	target, err := url.Parse(r.endpoint)
	if err != nil {
		t.Fatalf("cannot parse RustFS endpoint %q: %v", r.endpoint, err)
	}
	rp := httputil.NewSingleHostReverseProxy(target)
	r.proxy = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		time.Sleep(latency + time.Duration(rand.Float64()*jitter*float64(latency)))
		rp.ServeHTTP(w, req)
	}))
	r.proxyEndpoint = r.proxy.URL
	t.Cleanup(r.proxy.Close)
}

func (r *Rustfs) Stop() {
	r.process.Signal(os.Interrupt) //nolint:errcheck
	r.process.Wait()               //nolint:errcheck
}

func (r *Rustfs) Endpoint() string {
	if r.proxyEndpoint != "" {
		return r.proxyEndpoint
	}
	return r.endpoint
}

func (r *Rustfs) AccessKeyFile() string {
	return r.accessKeyFile
}

func (r *Rustfs) SecretKeyFile() string {
	return r.secretKeyFile
}

// OffloadDestination returns the offload destination inside RustfsBucket under the given prefix.
func (r *Rustfs) OffloadDestination(prefix string) string {
	return fmt.Sprintf("s3://%s/%s", RustfsBucket, prefix)
}

// OffloadFlags returns the flags for offloading to the given prefix inside RustfsBucket.
func (r *Rustfs) OffloadFlags(prefix string) []string {
	return []string{
		fmt.Sprintf("-offload.destination=%s", r.OffloadDestination(prefix)),
		fmt.Sprintf("-offload.s3.endpoint=%s", r.Endpoint()),
		"-offload.s3.forcePathStyle=true",
		fmt.Sprintf("-offload.s3.accessKeyFile=%s", r.accessKeyFile),
		fmt.Sprintf("-offload.s3.secretKeyFile=%s", r.secretKeyFile),
		"-offload.period=24h",
	}
}
