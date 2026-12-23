package node

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

type authority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pool *x509.CertPool
}

func sign(t *testing.T, tmpl *x509.Certificate, by *authority) (*x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	parent, signer := tmpl, key
	if by != nil {
		parent, signer = by.cert, by.key
	}
	tmpl.SerialNumber = big.NewInt(1)
	tmpl.NotBefore, tmpl.NotAfter = time.Now().Add(-time.Hour), time.Now().Add(time.Hour)
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, key.Public(), signer)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert, key
}

func newAuthority(t *testing.T) *authority {
	cert, key := sign(t, &x509.Certificate{IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}, nil)
	a := &authority{cert: cert, key: key, pool: x509.NewCertPool()}
	a.pool.AddCert(cert)
	return a
}

func (a *authority) config(t *testing.T, ip string) *tls.Config {
	cert, key := sign(t, &x509.Certificate{
		IPAddresses: []net.IP{net.ParseIP(ip)},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}, a)
	return &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{cert.Raw}, PrivateKey: key}},
		RootCAs:      a.pool, ClientCAs: a.pool, ClientAuth: tls.RequireAndVerifyClientCert,
	}
}

// exchange dials a node that has the server config, sends a byte and reports
// whether both sides accepted the other.
func exchange(t *testing.T, server, client *tls.Config) error {
	t.Helper()
	l, err := listenTLS("127.0.0.1:0", nil, server)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		c, err := l.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		b := make([]byte, 1)
		if _, err := c.Read(b); err == nil {
			c.Write(b)
		}
	}()
	d := &tlsStream{config: client}
	c, err := d.Dial(raft.ServerAddress(l.Listener.Addr().String()), 5*time.Second)
	if err != nil {
		return err
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Write([]byte{1}); err != nil {
		return err
	}
	_, err = c.Read(make([]byte, 1))
	return err
}

func TestStreamTrustsOnlyTheCluster(t *testing.T) {
	ours, theirs := newAuthority(t), newAuthority(t)
	node := ours.config(t, "127.0.0.1")
	if err := exchange(t, node, ours.config(t, "127.0.0.1")); err != nil {
		t.Fatal("a member was refused:", err)
	}

	// These skip their own checks: the server alone must turn them away.
	stranger := theirs.config(t, "127.0.0.1")
	stranger.InsecureSkipVerify = true
	if exchange(t, node, stranger) == nil {
		t.Error("accepted a certificate from another CA")
	}
	if exchange(t, node, &tls.Config{InsecureSkipVerify: true}) == nil {
		t.Error("accepted a dialler without a certificate")
	}

	if exchange(t, theirs.config(t, "127.0.0.1"), node) == nil {
		t.Error("dialled a node from another CA")
	}
	if exchange(t, ours.config(t, "127.0.0.2"), node) == nil {
		t.Error("dialled a node whose certificate names another address")
	}
}

// A connection that never speaks must not keep others out.
func TestSilentDiallerBlocksNobody(t *testing.T) {
	ca := newAuthority(t)
	l, err := listenTLS("127.0.0.1:0", nil, ca.config(t, "127.0.0.1"))
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	for range 2 {
		c, err := net.Dial("tcp", l.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
	}
	accepted := make(chan struct{})
	go func() {
		for range 2 {
			if c, err := l.Accept(); err == nil {
				defer c.Close()
			}
		}
		close(accepted)
	}()
	select {
	case <-accepted:
	case <-time.After(5 * time.Second):
		t.Error("a silent connection held up the next one")
	}
}
