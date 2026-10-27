package github

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestRESTClientAppTokenAndOperations(t *testing.T) {
	// Generate an ephemeral RSA key to test GitHub App JWT minting (FR-17).
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("gen rsa key: %v", err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(key),
	})

	var sawPRCreate, sawMerge, sawComment bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/app/installations/99/access_tokens":
			if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":      "ghs_test_install_token",
				"expires_at": time.Now().UTC().Add(time.Hour),
			})
		case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/app/pulls":
			_ = json.NewEncoder(w).Encode([]any{})
		case r.Method == http.MethodPost && r.URL.Path == "/repos/acme/app/pulls":
			sawPRCreate = true
			_ = json.NewEncoder(w).Encode(PRInfo{Number: 42, HTMLURL: "https://github.com/acme/app/pull/42", State: "open"})
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/check-runs"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"total_count": 2,
				"check_runs": []map[string]any{
					{"name": "unit-tests", "status": "completed", "conclusion": "success"},
					{"name": "lint", "status": "completed", "conclusion": "failure", "output": map[string]any{"title": "gofmt diff"}},
				},
			})
		case r.Method == http.MethodPut && r.URL.Path == "/repos/acme/app/pulls/42/merge":
			sawMerge = true
			_ = json.NewEncoder(w).Encode(map[string]any{"merged": true})
		case r.Method == http.MethodPost && r.URL.Path == "/repos/acme/app/issues/42/comments":
			sawComment = true
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewRESTClient(Config{
		BaseURL:        srv.URL,
		AppID:          "12345",
		InstallationID: "99",
		PrivateKeyPEM:  string(pemBytes),
	})

	ctx := context.Background()
	pr, err := client.CreateOrUpdatePR(ctx, "acme/app", "agent/codex-1/task-1", "main", "Test PR", "Summary")
	if err != nil || pr.Number != 42 || !sawPRCreate {
		t.Fatalf("CreateOrUpdatePR failed: pr=%v err=%v", pr, err)
	}

	ci, err := client.GetCIStatus(ctx, "acme/app", "abc123")
	if err != nil || ci.State != "failure" || len(ci.FailedChecks) != 1 {
		t.Fatalf("GetCIStatus unexpected: ci=%+v err=%v", ci, err)
	}

	if err := client.PostPRComment(ctx, "acme/app", 42, "handoff note"); err != nil || !sawComment {
		t.Fatalf("PostPRComment failed: %v", err)
	}

	if err := client.MergePR(ctx, "acme/app", 42, "squash"); err != nil || !sawMerge {
		t.Fatalf("MergePR failed: %v", err)
	}
}
