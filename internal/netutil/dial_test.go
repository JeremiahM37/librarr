package netutil

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestGuardedTransportBlocksLoopbackAtDialTime(t *testing.T) {
	t.Setenv("LIBRARR_INSECURE_ALLOW_PRIVATE_URLS", "")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("secret"))
	}))
	defer srv.Close()

	client := &http.Client{Transport: NewGuardedTransport()}
	// The URL passes a hostname-only check, but "localhost" resolves to
	// loopback at dial time - exactly what a rebinding attack relies on.
	_, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	req, _ := http.NewRequestWithContext(context.Background(), "GET", "http://localhost:"+port+"/", nil)
	if resp, err := client.Do(req); err == nil {
		resp.Body.Close()
		t.Fatal("expected loopback connection to be blocked")
	}
}

func TestGuardedTransportPrivateOverride(t *testing.T) {
	t.Setenv("LIBRARR_INSECURE_ALLOW_PRIVATE_URLS", "1")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("ok"))
	}))
	defer srv.Close()
	client := &http.Client{Transport: NewGuardedTransport()}
	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("override should allow loopback: %v", err)
	}
	resp.Body.Close()
}

func TestGuardedControlAlwaysBlocksMetadata(t *testing.T) {
	t.Setenv("LIBRARR_INSECURE_ALLOW_PRIVATE_URLS", "1")
	if err := guardedControl("tcp", "169.254.169.254:80", nil); err == nil {
		t.Fatal("metadata address must stay blocked even with the override")
	}
	if err := guardedControl("tcp", "93.184.216.34:443", nil); err != nil {
		t.Fatalf("public address should pass: %v", err)
	}
}
