package reply

import (
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
)

func TestDefaultReplyHTTPClientNegotiatesHTTP1ALPN(t *testing.T) {
	client := defaultReplyHTTPClient()
	tr, ok := client.Transport.(*http.Transport)
	if !ok || tr == nil {
		t.Fatalf("expected *http.Transport, got %T", client.Transport)
	}
	if tr.Protocols == nil || !tr.Protocols.HTTP1() || tr.Protocols.HTTP2() {
		t.Fatalf("expected HTTP/1.1-only Protocols, got %+v", tr.Protocols)
	}
	if tr.TLSClientConfig == nil || !slices.Equal(tr.TLSClientConfig.NextProtos, []string{"http/1.1"}) {
		t.Fatalf("expected ALPN NextProtos [http/1.1], got %+v", tr.TLSClientConfig)
	}

	var seenProto string
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenProto = r.Proto
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	// Clone transport TLS config so we trust the test server cert while keeping NextProtos: ["http/1.1"].
	testTr := tr.Clone()
	testTLS := tr.TLSClientConfig.Clone()
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	testTLS.RootCAs = pool
	testTr.TLSClientConfig = testTLS
	testClient := &http.Client{Timeout: client.Timeout, Transport: testTr}

	resp, err := testClient.Get(srv.URL + "/bot0/getMe")
	if err != nil {
		t.Fatalf("TLS GET failed: %v", err)
	}
	_ = resp.Body.Close()

	if resp.Proto != "HTTP/1.1" || seenProto != "HTTP/1.1" {
		t.Fatalf("negotiated proto = resp:%q server:%q, want HTTP/1.1", resp.Proto, seenProto)
	}
}
