package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

// docs/706 — a cluster admin CA and a frontend certificate from it for 127.0.0.1 and localhost, written by the
// frontend's own code (common::admin_ca, docs/705), the certificate's validity stretched to a hundred years so that the
// test does not expire.
const (
	testClusterCA = `-----BEGIN CERTIFICATE-----
MIIBqzCCAVKgAwIBAgIQWnTXrclqO91abJ7WbQsa5DAKBggqhkjOPQQDAjA2MRAw
DgYDVQQKDAdSYXB0eXJhMSIwIAYDVQQDDBlSYXB0eXJhIGFkbWluIENBIGNzaS10
ZXN0MB4XDTI2MTAyNDA1NDQ0OVoXDTQ2MTAyMDA1NDQ0OVowNjEQMA4GA1UECgwH
UmFwdHlyYTEiMCAGA1UEAwwZUmFwdHlyYSBhZG1pbiBDQSBjc2ktdGVzdDBZMBMG
ByqGSM49AgEGCCqGSM49AwEHA0IABD4qfzrbVXc9lxytJ7OSIrPe+7p0wpfMQAHh
9h+pYf+Kjewx2bEtSiiAeOIW4UXSOQxoNtKSMSLFwEWX0V3/9wujQjBAMA8GA1Ud
EwEB/wQFMAMBAf8wDgYDVR0PAQH/BAQDAgEGMB0GA1UdDgQWBBRA8SZxjvU9E67O
ArKWky+h0BoxhzAKBggqhkjOPQQDAgNHADBEAiAOeJTHqLN2NBD1BOasr++QekUY
6q50DT/oxJVgAKFkFQIgZJSQ2U1hiEPNC0MhdxaV5SnWbAenGjJ6YTMS92avhEU=
-----END CERTIFICATE-----`
	testFrontendCert = `-----BEGIN CERTIFICATE-----
MIIB8DCCAZegAwIBAgIQb+52tckozEjPJ431uSMO3zAKBggqhkjOPQQDAjA2MRAw
DgYDVQQKDAdSYXB0eXJhMSIwIAYDVQQDDBlSYXB0eXJhIGFkbWluIENBIGNzaS10
ZXN0MCAXDTI2MTAyNDA1NDQ0OVoYDzIxMjYxMDAxMDU0NDQ5WjA2MRAwDgYDVQQK
DAdSYXB0eXJhMSIwIAYDVQQDDBlSYXB0eXJhIGZyb250ZW5kIGNzaS10ZXN0MFkw
EwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEFUfUfqjEs1VWMFg/3hKLA95hRr1mtybt
5bmi0EB7tpImOFLMDh7kGXehvo5z2FUH0pgdpH8xhDkkS+04f7KdnaOBhDCBgTAO
BgNVHQ8BAf8EBAMCB4AwEwYDVR0lBAwwCgYIKwYBBQUHAwEwGgYDVR0RBBMwEYcE
fwAAAYIJbG9jYWxob3N0MB0GA1UdDgQWBBQe9/X1NOshgJWzht2gDzzVsSIc9TAf
BgNVHSMEGDAWgBRA8SZxjvU9E67OArKWky+h0BoxhzAKBggqhkjOPQQDAgNHADBE
AiBGB4rXRmOYoHKLfm2uZlJkfA4oh5R92fmAunlJYGe6kAIgM6vGY+bh6L5uyas3
ul7RDLezNnPNgiR24XhqP2yanIQ=
-----END CERTIFICATE-----`
	testFrontendKey = `-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgOYnqJtk+2qsEJEbF
QP+oz6Xkij4sE06PEFn96p1EdyqhRANCAAQVR9R+qMSzVVYwWD/eEosD3mFGvWa3
Ju3luaLQQHu2kiY4UswOHuQZd6G+jnPYVQfSmB2kfzGEOSRL7Th/sp2d
-----END PRIVATE KEY-----`
)

// adminAPIOverHTTPS serves /api/v1/health over HTTPS on loopback with the frontend's certificate and the CA's after it,
// as a frontend serves its admin API.
func adminAPIOverHTTPS(t *testing.T) *httptest.Server {
	pair, err := tls.X509KeyPair([]byte(testFrontendCert+"\n"+testClusterCA), []byte(testFrontendKey))
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{pair}}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

// anotherCA is a CA of its own, as another cluster's is.
func anotherCA(t *testing.T) string {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "another CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

// docs/706 — over HTTPS the driver takes a frontend's certificate under the cluster's admin CA it was given, and
// refuses it under another CA: that CA is all it trusts.
func TestTheAdminAPIOverHTTPSIsTrustedUnderTheClusterCAAlone(t *testing.T) {
	srv := adminAPIOverHTTPS(t)
	url := srv.URL
	c, err := NewRaptyraClient(url, "u", "p", testClusterCA)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.HealthCheck(); err != nil {
		t.Fatalf("a frontend's certificate under the cluster's admin CA was refused: %v", err)
	}
	other, err := NewRaptyraClient(url, "u", "p", anotherCA(t))
	if err != nil {
		t.Fatal(err)
	}
	err = other.HealthCheck()
	if err == nil || !strings.Contains(err.Error(), "certificate signed by unknown authority") {
		t.Fatalf("a frontend's certificate was taken under another CA: %v", err)
	}
}

// docs/706 — an https:// admin API without a CA to check it against is refused, saying where the CA comes from, as is
// an api-ca that holds no certificate; an http:// one is taken without.
func TestAnHTTPSAdminAPIWithoutTheClusterCAIsRefused(t *testing.T) {
	_, err := NewRaptyraClient("https://10.0.0.1:9092", "u", "p", "")
	if err == nil || !strings.Contains(err.Error(), "`raptyra admin ca`") || !strings.Contains(err.Error(), "api-ca") {
		t.Fatalf("an HTTPS admin API was taken without the cluster's admin CA: %v", err)
	}
	if _, err := NewRaptyraClient("https://10.0.0.1:9092", "u", "p", "not a certificate"); err == nil {
		t.Fatal("an api-ca holding no certificate was taken")
	}
	if _, err := NewRaptyraClient("10.0.0.1:9092", "u", "p", ""); err == nil {
		t.Fatal("an admin API URL with no scheme was taken")
	}
	if _, err := NewRaptyraClient("http://10.0.0.1:9092", "u", "p", ""); err != nil {
		t.Fatalf("a plain-HTTP admin API was refused: %v", err)
	}
}

// docs/706 — the driver's deployment gives the controller and each node the Secret's api-ca, if it has one.
func TestTheDeploymentGivesTheDriverTheSecretsCA(t *testing.T) {
	want := "- name: RAPTYRA_API_CA\n              valueFrom:\n                secretKeyRef:\n" +
		"                  name: raptyra-csi-secret\n                  key: api-ca\n                  optional: true\n"
	for _, f := range []string{"deploy/controller.yaml", "deploy/node.yaml"} {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(b), want) {
			t.Fatalf("%s does not give the driver the Secret's api-ca", f)
		}
	}
	main, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(main), `ca = os.Getenv("RAPTYRA_API_CA")`) ||
		!strings.Contains(string(main), "NewRaptyraClient(*apiURL, *apiUser, *apiPass, ca)") {
		t.Fatal("the driver does not take the CA from RAPTYRA_API_CA")
	}
}
