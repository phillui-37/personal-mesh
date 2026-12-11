package reply

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func buildTestTLSClient(t *testing.T, cert *x509.Certificate) *http.Client {
	t.Helper()
	client := defaultReplyHTTPClient()
	tr := client.Transport.(*http.Transport).Clone()
	testTLS := tr.TLSClientConfig.Clone()
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	testTLS.RootCAs = pool
	tr.TLSClientConfig = testTLS
	return &http.Client{Timeout: client.Timeout, Transport: tr}
}

func TestDefaultReplyHTTPClientNegotiatesHTTP1ALPN(t *testing.T) {
	client := defaultReplyHTTPClient()
	tr, ok := client.Transport.(*http.Transport)
	if !ok || tr == nil {
		t.Fatalf("expected *http.Transport, got %T", client.Transport)
	}
	if !tr.DisableKeepAlives {
		t.Fatalf("expected DisableKeepAlives=true on default reply transport")
	}
	if tr.Protocols == nil || !tr.Protocols.HTTP1() || tr.Protocols.HTTP2() {
		t.Fatalf("expected HTTP/1.1-only Protocols, got %+v", tr.Protocols)
	}
	if tr.TLSClientConfig == nil || !slices.Equal(tr.TLSClientConfig.NextProtos, []string{"http/1.1"}) {
		t.Fatalf("expected ALPN NextProtos [http/1.1], got %+v", tr.TLSClientConfig)
	}

	var seenProto string
	var seenClose bool
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenProto = r.Proto
		seenClose = r.Close
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	testClient := buildTestTLSClient(t, srv.Certificate())

	resp, err := testClient.Get(srv.URL + "/bot0/getMe")
	if err != nil {
		t.Fatalf("TLS GET failed: %v", err)
	}
	_ = resp.Body.Close()

	if resp.Proto != "HTTP/1.1" || seenProto != "HTTP/1.1" {
		t.Fatalf("negotiated proto = resp:%q server:%q, want HTTP/1.1", resp.Proto, seenProto)
	}
	if !seenClose {
		t.Fatalf("expected Connection: close (r.Close=true) with DisableKeepAlives=true")
	}
}

func TestTelegramPostPreWriteResetRetriesOnceAndPostWriteDoesNotRetry(t *testing.T) {
	origDelay := telegramPreWriteRetryDelay
	telegramPreWriteRetryDelay = 1 * time.Millisecond
	t.Cleanup(func() { telegramPreWriteRetryDelay = origDelay })

	makeAction := func(text string) contracts.OutboxAction {
		inBytes, _ := json.Marshal(map[string]any{
			"channel": "telegram",
			"address": "100001",
			"text":    text,
		})
		intentBytes, _ := json.Marshal(contracts.WorkIntent{
			SchemaVersion: "1",
			ActionID:      "act-retry-test",
			TaskID:        "task-retry-test",
			Consumer:      TelegramConsumerName,
			Operation:     "send",
			Input:         inBytes,
		})
		return contracts.OutboxAction{
			ActionID:  "act-retry-test",
			TaskID:    "task-retry-test",
			Consumer:  TelegramConsumerName,
			Operation: "send",
			Payload:   intentBytes,
		}
	}

	t.Run("pre_write_tls_reset_retries_once", func(t *testing.T) {
		certSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		certSrv.EnableHTTP2 = false
		certSrv.StartTLS()
		cert := certSrv.TLS.Certificates[0]
		x509Cert := certSrv.Certificate()
		certSrv.Close()

		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()

		var tcpAccepts, httpRequests atomic.Int32
		done := make(chan struct{})
		go func() {
			defer close(done)
			for {
				conn, aerr := ln.Accept()
				if aerr != nil {
					return
				}
				n := tcpAccepts.Add(1)
				if n == 1 {
					if tc, ok := conn.(*net.TCPConn); ok {
						_ = tc.SetLinger(0)
					}
					_ = conn.Close()
					continue
				}
				tlsConn := tls.Server(conn, &tls.Config{
					Certificates: []tls.Certificate{cert},
					NextProtos:   []string{"http/1.1"},
				})
				if herr := tlsConn.Handshake(); herr != nil {
					_ = tlsConn.Close()
					continue
				}
				req, rerr := http.ReadRequest(bufio.NewReader(tlsConn))
				if rerr == nil {
					_, _ = io.ReadAll(req.Body)
					_ = req.Body.Close()
					if req.Method == http.MethodPost && req.URL.Path == "/bottok-secret/sendMessage" {
						httpRequests.Add(1)
						_, _ = io.WriteString(tlsConn, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}")
					}
				}
				_ = tlsConn.Close()
				return
			}
		}()

		consumer := NewConsumer(Config{
			ConsumerName:    TelegramConsumerName,
			TelegramAPIBase: "https://" + ln.Addr().String(),
			TelegramToken:   "tok-secret",
			HTTPClient:      buildTestTLSClient(t, x509Cert),
		})
		res, err := consumer.Dispatch(context.Background(), makeAction("hello"))
		_ = ln.Close()
		<-done

		if err != nil {
			t.Fatalf("expected retry to succeed after pre-write reset, got %v", err)
		}
		if res == nil || res.Status != "succeeded" {
			t.Fatalf("unexpected result: %+v", res)
		}
		if tcpAccepts.Load() != 2 || httpRequests.Load() != 1 {
			t.Fatalf("tcpAccepts=%d httpRequests=%d, want 2 and 1", tcpAccepts.Load(), httpRequests.Load())
		}
	})

	t.Run("post_write_reset_does_not_retry", func(t *testing.T) {
		var httpRequests atomic.Int32
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			httpRequests.Add(1)
			_, _ = io.ReadAll(r.Body)
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, herr := hj.Hijack(); herr == nil {
					_ = conn.Close()
					return
				}
			}
			t.Errorf("ResponseWriter does not support Hijacker")
		}))
		srv.EnableHTTP2 = false
		srv.StartTLS()
		defer srv.Close()

		consumer := NewConsumer(Config{
			ConsumerName:    TelegramConsumerName,
			TelegramAPIBase: srv.URL,
			TelegramToken:   "tok-secret",
			HTTPClient:      buildTestTLSClient(t, srv.Certificate()),
		})
		_, err := consumer.Dispatch(context.Background(), makeAction("hello"))
		if err == nil {
			t.Fatal("expected post-write reset error, got nil")
		}
		var urlErr *url.Error
		if !errors.As(err, &urlErr) {
			t.Fatalf("expected wrapped *url.Error, got %T: %v", err, err)
		}
		if strings.Contains(err.Error(), "tok-secret") {
			t.Fatalf("token leaked in error: %v", err)
		}
		if httpRequests.Load() != 1 {
			t.Fatalf("httpRequests=%d, want 1 (must not retry after headers written)", httpRequests.Load())
		}
	})
}
