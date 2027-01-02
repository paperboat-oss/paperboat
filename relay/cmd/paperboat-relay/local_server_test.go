package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/shared/edgeports"
)

// Port 443 of a machine with a server and a node is the edge's, which may open it after the relay started: the relay's first call
// goes to the server's proxy itself.
func TestRelayAsksTheServerBesideItWithoutPort443(t *testing.T) {
	dir := t.TempDir()
	write := func(name string, data []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "relay"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), DNSNames: []string{"relay.example.test"}}
	der, err := x509.CreateCertificate(rand.Reader, template, template, public, private)
	if err != nil {
		t.Fatal(err)
	}
	key, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		t.Fatal(err)
	}
	certificate := write("tls.crt", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	arguments := []string{"paperboat-relay", "-listen", "127.0.0.1:10000", "-wss-listen", "127.0.0.1:10001", "-tls-cert", certificate,
		"-tls-key", write("tls.key", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key})),
		"-jwks", write("jwks.json", fmt.Appendf(nil, `{"keys":[{"kty":"OKP","crv":"Ed25519","alg":"EdDSA","use":"sig","kid":"test","x":%q}]}`, base64.RawURLEncoding.EncodeToString(public))),
		"-issuer", "https://api.example.test", "-node-id", "relay", "-node-generation", "1", "-control-url", "https://api.example.test",
		"-control-credential-file", write("credential", []byte(strings.Repeat("test", 16)))}
	originalArgs := os.Args
	t.Cleanup(func() { os.Args = originalArgs })
	for name, more := range map[string][]string{"public certificate": nil, "the proxy's own CA": {"-control-ca", certificate}} {
		t.Run(name, func(t *testing.T) {
			proxy, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer proxy.Close()
			asked := make(chan struct{}, 8)
			go func() {
				for {
					conn, err := proxy.Accept()
					if err != nil {
						return
					}
					conn.Close()
					asked <- struct{}{}
				}
			}()
			t.Setenv(edgeports.LocalHTTPSEnv, proxy.Addr().String()+" api.example.test")
			os.Args = append(append(append([]string{}, arguments...), "-node-state", filepath.Join(t.TempDir(), "state.json")), more...)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			err = runContext(ctx)
			if err == nil {
				t.Fatal("a relay without a lease started")
			}
			select {
			case <-asked:
			case <-time.After(time.Second):
				t.Fatalf("the proxy on this machine was not asked: %v", err)
			}
		})
	}
}
