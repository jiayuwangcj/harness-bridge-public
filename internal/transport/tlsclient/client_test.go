package tlsclient

import (
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPrivateCATrustKeepsTLSValidation(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	defer server.Close()
	client, e := New("", time.Second)
	if e != nil {
		t.Fatal(e)
	}
	if r, e := client.Get(server.URL); e == nil {
		r.Body.Close()
		t.Fatal("untrusted cert accepted")
	}
	path := filepath.Join(t.TempDir(), "ca.pem")
	if e = os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0600); e != nil {
		t.Fatal(e)
	}
	client, e = New(path, time.Second)
	if e != nil {
		t.Fatal(e)
	}
	r, e := client.Get(server.URL)
	if e != nil {
		t.Fatal(e)
	}
	r.Body.Close()
	if r.StatusCode != 204 {
		t.Fatal(r.StatusCode)
	}
	if client.Transport.(*http.Transport).TLSClientConfig.InsecureSkipVerify {
		t.Fatal("TLS validation disabled")
	}
	if e = os.Chmod(path, 0644); e != nil {
		t.Fatal(e)
	}
	if _, e = New(path, time.Second); e == nil {
		t.Fatal("unprotected operator file accepted")
	}
}
