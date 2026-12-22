package main

import (
	"context"
	"flag"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/suka712/retsu"
)

// TestServeTLS runs the server command with a certificate and token, and talks
// to it as the CLI would.
func TestServeTLS(t *testing.T) {
	dir := t.TempDir()
	cert, key := filepath.Join(dir, "cert"), filepath.Join(dir, "key")
	out, err := exec.Command("openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
		"-days", "1", "-subj", "/CN=retsu", "-addext", "subjectAltName=IP:127.0.0.1", "-keyout", key, "-out", cert).CombinedOutput()
	if err != nil {
		t.Skipf("openssl: %v\n%s", err, out)
	}
	free := func() string {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		return l.Addr().String()
	}
	api := free()
	t.Setenv("RETSU_TOKEN", "secret")
	t.Setenv("RETSU_ADDRS", api)
	t.Setenv("RETSU_CA", cert)

	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runServer(ctx, flag.NewFlagSet("server", flag.ContinueOnError), []string{"-data", filepath.Join(dir, "data"),
			"-raft", free(), "-api", api, "-http", "", "-tls-cert", cert, "-tls-key", key})
	}()
	if err := withClient(ctx, func(ctx context.Context, c *retsu.Client) error {
		_, err := c.Enqueue(ctx, retsu.Job{Queue: "q"})
		return err
	}); err != nil {
		t.Error(err)
	}
	// Plaintext must not get through.
	os.Unsetenv("RETSU_CA")
	c, err := dial()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	pctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if _, err := c.Enqueue(pctx, retsu.Job{Queue: "q"}); err == nil {
		t.Error("plaintext accepted")
	}
	stop()
	if err := <-done; err != nil {
		t.Error("shutdown:", err)
	}
}
