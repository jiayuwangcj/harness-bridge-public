package balance

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

const validBalance = `{"is_available":true,"balance_infos":[{"currency":"CNY","total_balance":"12.34000001","granted_balance":"2.34","topped_up_balance":"10.00000001"},{"currency":"USD","total_balance":"0.00","granted_balance":"0.00","topped_up_balance":"0.00"}]}`

func TestDeepSeekReadIsBoundedKeyScopedAndPreservesDecimals(t *testing.T) {
	key := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(key, []byte("fake-secret\n"), 0600); err != nil {
		t.Fatal(err)
	}
	calls := 0
	d := &DeepSeek{KeyFile: key, Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.Method != "GET" || r.URL.String() != "https://api.deepseek.com/user/balance" || r.Header.Get("Authorization") != "Bearer fake-secret" || r.Body != nil {
			t.Fatal("incorrect balance request")
		}
		deadline, ok := r.Context().Deadline()
		if !ok || time.Until(deadline) > 1500*time.Millisecond {
			t.Fatal("unbounded balance query")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(validBalance))}, nil
	})}
	b := d.ReadBalance(t.Context())
	if b.Validate() != nil || b.Status != "available" || b.Balances[0].Total != "12.34000001" || len(b.Balances) != 2 || calls != 1 {
		t.Fatal("invalid balance snapshot")
	}
	// A new caller uses the current private key; no global credential or stale
	// account cache may leak between execution instances.
	if err := os.Remove(key); err != nil {
		t.Fatal(err)
	}
	if b = d.ReadBalance(t.Context()); b.Status != "unavailable" || calls != 1 {
		t.Fatal("missing key used another account")
	}
}

func TestDeepSeekFailuresNeverLeakOrRetryAndNextReaderCanRecover(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		status     int
		failure    bool
	}{
		{"unauthorized", "fake-secret private upstream error", 401, false},
		{"server", "fake-secret", 503, false},
		{"redirect", validBalance, 302, false},
		{"lost-response", "", 0, true},
		{"truncated", `{"is_available":true,`, 200, false},
		{"missing-available", `{"balance_infos":[]}`, 200, false},
		{"missing-balances", `{"is_available":true}`, 200, false},
		{"bad-decimal", strings.Replace(validBalance, "12.34000001", "NaN", 1), 200, false},
		{"duplicate-currency", strings.Replace(validBalance, "USD", "CNY", 1), 200, false},
		{"trailing-json", validBalance + `{}`, 200, false},
		{"oversize", strings.Repeat("x", 65537), 200, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key := filepath.Join(t.TempDir(), "key")
			if err := os.WriteFile(key, []byte("fake-secret"), 0600); err != nil {
				t.Fatal(err)
			}
			calls := 0
			d := &DeepSeek{KeyFile: key, Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
				calls++
				if tc.failure {
					return nil, errors.New("fake-secret private upstream error")
				}
				return &http.Response{StatusCode: tc.status, Header: http.Header{"Location": []string{"https://other.example/leak"}}, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
			})}
			b := d.ReadBalance(t.Context())
			raw, _ := json.Marshal(b)
			if b.Status != "unavailable" || b.Validate() != nil || calls != 1 || strings.Contains(string(raw), "fake-secret") || strings.Contains(string(raw), "upstream") {
				t.Fatal("failure leaked or retried")
			}
			fresh := &DeepSeek{KeyFile: key, Transport: roundTrip(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(validBalance))}, nil
			})}
			if b := fresh.ReadBalance(t.Context()); b.Status != "available" {
				t.Fatal("new caller could not recover read")
			}
		})
	}
}

func TestDeepSeekCancellationAndInsufficientBalanceAreDistinct(t *testing.T) {
	key := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(key, []byte("fake-secret"), 0600); err != nil {
		t.Fatal(err)
	}
	d := &DeepSeek{KeyFile: key, Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		<-r.Context().Done()
		return nil, r.Context().Err()
	})}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if b := d.ReadBalance(ctx); b.Status != "unavailable" || b.IsAvailable != nil {
		t.Fatal("failed read fabricated zero funds")
	}
	d.Transport = roundTrip(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(strings.Replace(validBalance, `true`, `false`, 1)))}, nil
	})
	if b := d.ReadBalance(t.Context()); b.Status != "available" || b.IsAvailable == nil || *b.IsAvailable {
		t.Fatal("real insufficient balance lost")
	}
}

func TestDeepSeekEndpointIdentificationDoesNotTrustModelAliases(t *testing.T) {
	for _, base := range []string{"https://api.deepseek.com", "https://api.deepseek.com/", "https://api.deepseek.com/v1", "https://api.deepseek.com/anthropic"} {
		if !DeepSeekBase(base) {
			t.Fatal("official endpoint not recognized")
		}
	}
	for _, base := range []string{"https://api.anthropic.com", "https://proxy.example/deepseek", "https://api.deepseek.com.attacker.example/anthropic", "https://api.deepseek.com@other.example/", "http://api.deepseek.com", "https://api.deepseek.com/anthropic?key=x", "https://api.deepseek.com/unrelated"} {
		if DeepSeekBase(base) {
			t.Fatal("unrelated credential selected")
		}
	}
}
