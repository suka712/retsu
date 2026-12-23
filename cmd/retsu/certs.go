package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Nothing renews certificates, and an expired one would stop the cluster.
const certLifetime = 10 * 365 * 24 * time.Hour

func mutualTLS(caFile, certFile, keyFile string) (*tls.Config, error) {
	pair, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	ca, err := os.ReadFile(caFile)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("%s holds no certificate", caFile)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{pair}, RootCAs: pool, ClientCAs: pool,
		ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13,
	}, nil
}

func certs(_ context.Context, fs *flag.FlagSet, args []string) error {
	dir := fs.String("dir", "certs", "where to put them")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), `Issues a certificate for each ID=HOST[,HOST...] argument, for example
  retsu certs n1=10.0.0.1 n2=10.0.0.2 n3=10.0.0.3
as DIR/ID.crt and DIR/ID.key, making a CA in DIR first if there is none. Give
each node ca.crt and its own pair. Keep ca.key off the nodes: whoever has it can
join the cluster.`)
		fs.PrintDefaults()
	}
	fs.Parse(args)
	if fs.NArg() == 0 {
		return errors.New("certs needs at least one ID=HOST")
	}
	if err := os.MkdirAll(*dir, 0o700); err != nil {
		return err
	}
	ca, err := loadOrMakeCA(*dir)
	if err != nil {
		return err
	}
	for _, arg := range fs.Args() {
		id, hosts, ok := strings.Cut(arg, "=")
		if !ok || id == "" || id == "ca" || id != filepath.Base(id) || hosts == "" {
			return fmt.Errorf("%q is not ID=HOST", arg)
		}
		t := &x509.Certificate{
			Subject:     pkix.Name{CommonName: id},
			KeyUsage:    x509.KeyUsageDigitalSignature,
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		}
		for _, h := range strings.Split(hosts, ",") {
			if ip := net.ParseIP(h); ip != nil {
				t.IPAddresses = append(t.IPAddresses, ip)
			} else {
				t.DNSNames = append(t.DNSNames, h)
			}
		}
		if err := issue(filepath.Join(*dir, id), t, ca.Leaf, ca.PrivateKey); err != nil {
			return err
		}
		fmt.Println(filepath.Join(*dir, id+".crt"))
	}
	return nil
}

func loadOrMakeCA(dir string) (tls.Certificate, error) {
	base := filepath.Join(dir, "ca")
	ca, err := tls.LoadX509KeyPair(base+".crt", base+".key")
	if !errors.Is(err, fs.ErrNotExist) {
		return ca, err
	}
	t := &x509.Certificate{
		Subject: pkix.Name{CommonName: "Retsu cluster CA"}, IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign,
	}
	if err := issue(base, t, nil, nil); err != nil {
		return ca, err
	}
	return tls.LoadX509KeyPair(base+".crt", base+".key")
}

// issue writes a new key and certificate, self-signed if there is no parent. It
// refuses to replace a key.
func issue(base string, t, parent *x509.Certificate, signer any) error {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	if parent == nil {
		parent, signer = t, key
	}
	t.NotBefore = time.Now().Add(-time.Hour) // clocks differ
	t.NotAfter = t.NotBefore.Add(certLifetime)
	cert, err := x509.CreateCertificate(rand.Reader, t, parent, key.Public(), signer)
	if err != nil {
		return err
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return err
	}
	if err := writePEM(base+".key", "PRIVATE KEY", der, 0o600); err != nil {
		return err
	}
	return writePEM(base+".crt", "CERTIFICATE", cert, 0o644)
}

func writePEM(path, kind string, der []byte, mode os.FileMode) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return err
	}
	return errors.Join(pem.Encode(f, &pem.Block{Type: kind, Bytes: der}), f.Close())
}
