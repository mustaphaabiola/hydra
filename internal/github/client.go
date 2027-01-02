package github

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// PRInfo holds basic Pull Request metadata.
type PRInfo struct {
	Number         int    `json:"number"`
	HTMLURL        string `json:"html_url"`
	State          string `json:"state"`
	Mergeable      *bool  `json:"mergeable,omitempty"`
	MergeableState string `json:"mergeable_state,omitempty"`
	HeadSHA        string `json:"head_sha,omitempty"`
}

// CheckRunInfo describes one individual GitHub Actions check run.
type CheckRunInfo struct {
	Name        string    `json:"name"`
	Status      string    `json:"status"`     // queued, in_progress, completed
	Conclusion  string    `json:"conclusion"` // success, failure, neutral, cancelled, timed_out, action_required, skipped
	HeadSHA     string    `json:"head_sha,omitempty"`
	CompletedAt time.Time `json:"completed_at,omitempty"`
	Title       string    `json:"title,omitempty"`
	Summary     string    `json:"summary,omitempty"`
}

// CIResult summarizes GitHub Actions check runs and commit statuses (FR-14).
type CIResult struct {
	State          string         `json:"state"` // "success", "failure", "pending", "none"
	Summary        string         `json:"summary"`
	FailedChecks   []string       `json:"failed_checks,omitempty"`
	CheckRuns      []CheckRunInfo `json:"check_runs,omitempty"`
	TotalChecks    int            `json:"total_checks"`
	CompletedCount int            `json:"completed_count"`
}

// DeploymentResult summarizes the latest GitHub Deployment status for a merged commit SHA.
type DeploymentResult struct {
	State       string `json:"state"` // "success", "failure", "error", "pending", "in_progress", "queued", "none"
	Environment string `json:"environment,omitempty"`
	SHA         string `json:"sha,omitempty"`
	WorkerName  string `json:"worker_name,omitempty"`
	Description string `json:"description,omitempty"`
	TargetURL   string `json:"target_url,omitempty"`
}

// Client is the interface the Hub uses to interact with GitHub.
type Client interface {
	CreateOrUpdatePR(ctx context.Context, repo, head, base, title, body string) (*PRInfo, error)
	GetCIStatus(ctx context.Context, repo, ref string) (*CIResult, error)
	GetPR(ctx context.Context, repo string, prNumber int) (*PRInfo, error)
	MergePR(ctx context.Context, repo string, prNumber int, method string) error
	PostPRComment(ctx context.Context, repo string, prNumber int, body string) error
	WriteAgentState(ctx context.Context, repo, filePath, content, commitMessage string) error
}

// VerifiedMerger extends Client with exact head-SHA verification and merge commit SHA return.
type VerifiedMerger interface {
	MergePRWithSHA(ctx context.Context, repo string, prNumber int, method, expectedHeadSHA string) (string, error)
}

// DeploymentMonitor extends Client with GitHub Deployments health checks.
type DeploymentMonitor interface {
	GetDeploymentStatus(ctx context.Context, repo, ref string) (*DeploymentResult, error)
}

// RefResolver extends Client with remote branch head SHA resolution.
type RefResolver interface {
	GetRefSHA(ctx context.Context, repo, branch string) (string, error)
}

// WorkflowDispatcher extends Client with fresh test-only workflow dispatch for infra failures.
type WorkflowDispatcher interface {
	DispatchWorkflow(ctx context.Context, repo, workflowID, ref string, inputs map[string]any) error
}

// Config configures GitHub authentication (PAT or GitHub App installation token, FR-17).
type Config struct {
	BaseURL        string // defaults to https://api.github.com
	Token          string // fine-grained PAT
	AppID          string // GitHub App ID
	InstallationID string // GitHub App Installation ID
	PrivateKeyPEM  string // RSA private key PEM for GitHub App
	HTTPClient     *http.Client
}

type RESTClient struct {
	cfg        Config
	httpClient *http.Client

	mu          sync.Mutex
	cachedToken string
	tokenExpiry time.Time
}

func NewRESTClient(cfg Config) *RESTClient {
	if cfg.BaseURL == "" {
		cfg.BaseURL = "https://api.github.com"
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	return &RESTClient{cfg: cfg, httpClient: hc}
}

func (c *RESTClient) Configured() bool {
	return c.cfg.Token != "" || (c.cfg.AppID != "" && c.cfg.InstallationID != "" && c.cfg.PrivateKeyPEM != "")
}

func splitRepo(repo string) (string, string, error) {
	parts := strings.Split(strings.Trim(repo, "/"), "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", fmt.Errorf("invalid repo %q (expected owner/repo)", repo)
	}
	return parts[0], parts[1], nil
}

// authToken returns either the static PAT or a freshly minted GitHub App installation token (FR-17).
func (c *RESTClient) authToken(ctx context.Context) (string, error) {
	if c.cfg.Token != "" {
		return c.cfg.Token, nil
	}
	if c.cfg.AppID == "" || c.cfg.InstallationID == "" || c.cfg.PrivateKeyPEM == "" {
		return "", errors.New("github auth not configured (set token or app credentials)")
	}

	c.mu.Lock()
	if c.cachedToken != "" && time.Now().Before(c.tokenExpiry.Add(-2*time.Minute)) {
		tok := c.cachedToken
		c.mu.Unlock()
		return tok, nil
	}
	c.mu.Unlock()

	jwtTok, err := signAppJWT(c.cfg.AppID, c.cfg.PrivateKeyPEM, time.Now().UTC())
	if err != nil {
		return "", fmt.Errorf("sign github app jwt: %w", err)
	}

	endpoint := fmt.Sprintf("%s/app/installations/%s/access_tokens", c.cfg.BaseURL, url.PathEscape(c.cfg.InstallationID))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+jwtTok)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", fmt.Errorf("mint installation token: status %d: %s", resp.StatusCode, string(b))
	}
	var out struct {
		Token     string    `json:"token"`
		ExpiresAt time.Time `json:"expires_at"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", err
	}

	c.mu.Lock()
	c.cachedToken = out.Token
	c.tokenExpiry = out.ExpiresAt
	c.mu.Unlock()
	return out.Token, nil
}

func signAppJWT(appID, pemKey string, now time.Time) (string, error) {
	block, _ := pem.Decode([]byte(pemKey))
	if block == nil {
		return "", errors.New("invalid PEM private key")
	}
	var rsaKey *rsa.PrivateKey
	if k, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
		rsaKey = k
	} else if k2, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		var ok bool
		rsaKey, ok = k2.(*rsa.PrivateKey)
		if !ok {
			return "", errors.New("PKCS8 key is not RSA")
		}
	} else {
		return "", errors.New("failed to parse RSA private key")
	}

	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"RS256","typ":"JWT"}`))
	claimsBytes, _ := json.Marshal(map[string]any{
		"iat": now.Add(-60 * time.Second).Unix(),
		"exp": now.Add(9 * time.Minute).Unix(),
		"iss": appID,
	})
	claims := base64.RawURLEncoding.EncodeToString(claimsBytes)
	signingInput := header + "." + claims

	hash := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, rsaKey, crypto.SHA256, hash[:])
	if err != nil {
		return "", err
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

func (c *RESTClient) doJSON(ctx context.Context, method, path string, body any, out any) (int, error) {
	tok, err := c.authToken(ctx)
	if err != nil {
		return 0, err
	}
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.cfg.BaseURL+path, r)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	respBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 300 {
		return resp.StatusCode, fmt.Errorf("github %s %s: status %d: %s", method, path, resp.StatusCode, string(respBytes))
	}
	if out != nil && len(respBytes) > 0 {
		if err := json.Unmarshal(respBytes, out); err != nil {
			return resp.StatusCode, err
		}
	}
	return resp.StatusCode, nil
}

// CreateOrUpdatePR opens a new PR or updates an existing open PR for the branch (FR-13).
func (c *RESTClient) CreateOrUpdatePR(ctx context.Context, repo, head, base, title, body string) (*PRInfo, error) {
	owner, name, err := splitRepo(repo)
	if err != nil {
		return nil, err
	}

	// Check for existing open PR on this head branch.
	listPath := fmt.Sprintf("/repos/%s/%s/pulls?state=open&head=%s", owner, name, url.QueryEscape(owner+":"+head))
	var existing []struct {
		Number  int    `json:"number"`
		HTMLURL string `json:"html_url"`
		State   string `json:"state"`
	}
	if _, err := c.doJSON(ctx, http.MethodGet, listPath, nil, &existing); err == nil && len(existing) > 0 {
		prNum := existing[0].Number
		patchPath := fmt.Sprintf("/repos/%s/%s/pulls/%d", owner, name, prNum)
		var updated PRInfo
		if _, err := c.doJSON(ctx, http.MethodPatch, patchPath, map[string]any{
			"title": title,
			"body":  body,
		}, &updated); err != nil {
			return nil, err
		}
		return &updated, nil
	}

	createPath := fmt.Sprintf("/repos/%s/%s/pulls", owner, name)
	var created PRInfo
	if _, err := c.doJSON(ctx, http.MethodPost, createPath, map[string]any{
		"title": title,
		"head":  head,
		"base":  base,
		"body":  body,
	}, &created); err != nil {
		return nil, err
	}
	return &created, nil
}

// GetPR returns PR metadata including mergeability for stale-base/conflict detection (FR-15).
func (c *RESTClient) GetPR(ctx context.Context, repo string, prNumber int) (*PRInfo, error) {
	owner, name, err := splitRepo(repo)
	if err != nil {
		return nil, err
	}
	path := fmt.Sprintf("/repos/%s/%s/pulls/%d", owner, name, prNumber)
	var raw struct {
		Number         int    `json:"number"`
		HTMLURL        string `json:"html_url"`
		State          string `json:"state"`
		Mergeable      *bool  `json:"mergeable"`
		MergeableState string `json:"mergeable_state"`
		Head           struct {
			SHA string `json:"sha"`
		} `json:"head"`
	}
	if _, err := c.doJSON(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}
	return &PRInfo{
		Number:         raw.Number,
		HTMLURL:        raw.HTMLURL,
		State:          raw.State,
		Mergeable:      raw.Mergeable,
		MergeableState: raw.MergeableState,
		HeadSHA:        raw.Head.SHA,
	}, nil
}

// GetCIStatus aggregates GitHub Actions check runs for a commit SHA or branch ref (FR-14).
func (c *RESTClient) GetCIStatus(ctx context.Context, repo, ref string) (*CIResult, error) {
	owner, name, err := splitRepo(repo)
	if err != nil {
		return nil, err
	}
	path := fmt.Sprintf("/repos/%s/%s/commits/%s/check-runs", owner, name, url.PathEscape(ref))
	var resp struct {
		TotalCount int `json:"total_count"`
		CheckRuns  []struct {
			Name        string    `json:"name"`
			Status      string    `json:"status"`     // queued, in_progress, completed
			Conclusion  string    `json:"conclusion"` // success, failure, neutral, cancelled, timed_out, action_required, skipped
			HeadSHA     string    `json:"head_sha"`
			CompletedAt time.Time `json:"completed_at"`
			Output      struct {
				Title   string `json:"title"`
				Summary string `json:"summary"`
			} `json:"output"`
		} `json:"check_runs"`
	}
	if _, err := c.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return nil, err
	}
	if resp.TotalCount == 0 || len(resp.CheckRuns) == 0 {
		return &CIResult{State: "none", Summary: "no check runs found"}, nil
	}

	res := &CIResult{TotalChecks: len(resp.CheckRuns)}
	anyPending := false
	var failDetails []string
	for _, cr := range resp.CheckRuns {
		res.CheckRuns = append(res.CheckRuns, CheckRunInfo{
			Name:        cr.Name,
			Status:      cr.Status,
			Conclusion:  cr.Conclusion,
			HeadSHA:     cr.HeadSHA,
			CompletedAt: cr.CompletedAt,
			Title:       cr.Output.Title,
			Summary:     cr.Output.Summary,
		})
		if cr.Status != "completed" {
			anyPending = true
			continue
		}
		res.CompletedCount++
		switch cr.Conclusion {
		case "success", "neutral", "skipped":
		default:
			res.FailedChecks = append(res.FailedChecks, cr.Name)
			detail := fmt.Sprintf("%s (%s)", cr.Name, cr.Conclusion)
			if cr.Output.Title != "" {
				detail += ": " + cr.Output.Title
			}
			if cr.Output.Summary != "" {
				s := cr.Output.Summary
				if len(s) > 300 {
					s = s[:300] + "..."
				}
				detail += " — " + s
			}
			failDetails = append(failDetails, detail)
		}
	}

	if len(res.FailedChecks) > 0 {
		res.State = "failure"
		res.Summary = "Failing checks: " + strings.Join(failDetails, "; ")
	} else if anyPending {
		res.State = "pending"
		res.Summary = fmt.Sprintf("%d/%d checks completed", res.CompletedCount, res.TotalChecks)
	} else {
		res.State = "success"
		res.Summary = fmt.Sprintf("All %d checks passed", res.TotalChecks)
	}
	return res, nil
}

// MergePR merges an approved Pull Request (FR-03, FR-14).
func (c *RESTClient) MergePR(ctx context.Context, repo string, prNumber int, method string) error {
	_, err := c.MergePRWithSHA(ctx, repo, prNumber, method, "")
	return err
}

// MergePRWithSHA merges a PR while enforcing GitHub's exact head SHA guard when expectedHeadSHA is set.
func (c *RESTClient) MergePRWithSHA(ctx context.Context, repo string, prNumber int, method, expectedHeadSHA string) (string, error) {
	owner, name, err := splitRepo(repo)
	if err != nil {
		return "", err
	}
	if method == "" {
		method = "squash"
	}
	payload := map[string]any{
		"merge_method": method,
	}
	if expectedHeadSHA != "" {
		payload["sha"] = expectedHeadSHA
	}
	var out struct {
		SHA     string `json:"sha"`
		Merged  bool   `json:"merged"`
		Message string `json:"message"`
	}
	path := fmt.Sprintf("/repos/%s/%s/pulls/%d/merge", owner, name, prNumber)
	_, err = c.doJSON(ctx, http.MethodPut, path, payload, &out)
	return out.SHA, err
}

// GetDeploymentStatus inspects the latest GitHub Deployment and its statuses for ref/SHA.
func (c *RESTClient) GetDeploymentStatus(ctx context.Context, repo, ref string) (*DeploymentResult, error) {
	owner, name, err := splitRepo(repo)
	if err != nil {
		return nil, err
	}
	if ref == "" {
		return &DeploymentResult{State: "none"}, nil
	}
	depPath := fmt.Sprintf("/repos/%s/%s/deployments?sha=%s&per_page=1", owner, name, url.QueryEscape(ref))
	var deps []struct {
		ID          int64  `json:"id"`
		Environment string `json:"environment"`
	}
	if _, err := c.doJSON(ctx, http.MethodGet, depPath, nil, &deps); err != nil {
		return nil, err
	}
	if len(deps) == 0 {
		return &DeploymentResult{State: "none"}, nil
	}
	stPath := fmt.Sprintf("/repos/%s/%s/deployments/%d/statuses?per_page=1", owner, name, deps[0].ID)
	var statuses []struct {
		State       string `json:"state"`
		Description string `json:"description"`
		TargetURL   string `json:"target_url"`
	}
	if _, err := c.doJSON(ctx, http.MethodGet, stPath, nil, &statuses); err != nil {
		return nil, err
	}
	if len(statuses) == 0 {
		return &DeploymentResult{State: "pending", Environment: deps[0].Environment}, nil
	}
	return &DeploymentResult{
		State:       strings.ToLower(statuses[0].State),
		Environment: deps[0].Environment,
		SHA:         ref,
		Description: statuses[0].Description,
		TargetURL:   statuses[0].TargetURL,
	}, nil
}

// GetRefSHA resolves the current remote commit SHA of a branch on GitHub.
func (c *RESTClient) GetRefSHA(ctx context.Context, repo, branch string) (string, error) {
	owner, name, err := splitRepo(repo)
	if err != nil {
		return "", err
	}
	if branch == "" {
		branch = "main"
	}
	path := fmt.Sprintf("/repos/%s/%s/git/ref/heads/%s", owner, name, url.PathEscape(branch))
	var out struct {
		Object struct {
			SHA string `json:"sha"`
		} `json:"object"`
	}
	if _, err := c.doJSON(ctx, http.MethodGet, path, nil, &out); err != nil {
		return "", err
	}
	return out.Object.SHA, nil
}

// DispatchWorkflow triggers a fresh GitHub Actions workflow_dispatch on the specified ref.
func (c *RESTClient) DispatchWorkflow(ctx context.Context, repo, workflowID, ref string, inputs map[string]any) error {
	owner, name, err := splitRepo(repo)
	if err != nil {
		return err
	}
	path := fmt.Sprintf("/repos/%s/%s/actions/workflows/%s/dispatches", owner, name, url.PathEscape(workflowID))
	payload := map[string]any{"ref": ref}
	if len(inputs) > 0 {
		payload["inputs"] = inputs
	}
	_, err = c.doJSON(ctx, http.MethodPost, path, payload, nil)
	return err
}

// PostPRComment posts a structured handoff or review comment on a PR (FR-16).
func (c *RESTClient) PostPRComment(ctx context.Context, repo string, prNumber int, body string) error {
	owner, name, err := splitRepo(repo)
	if err != nil {
		return err
	}
	path := fmt.Sprintf("/repos/%s/%s/issues/%d/comments", owner, name, prNumber)
	_, err = c.doJSON(ctx, http.MethodPost, path, map[string]any{"body": body}, nil)
	return err
}

// WriteAgentState stores durable cross-agent memory on the orphan branch `refs/heads/agent-state` (FR-16, NFR-05).
func (c *RESTClient) WriteAgentState(ctx context.Context, repo, filePath, content, commitMessage string) error {
	owner, name, err := splitRepo(repo)
	if err != nil {
		return err
	}
	const stateBranch = "agent-state"

	// Ensure orphan branch exists; if not, create an orphan commit via Git Data API.
	refPath := fmt.Sprintf("/repos/%s/%s/git/ref/heads/%s", owner, name, stateBranch)
	var refResp struct {
		Object struct {
			SHA string `json:"sha"`
		} `json:"object"`
	}
	status, err := c.doJSON(ctx, http.MethodGet, refPath, nil, &refResp)
	if err != nil && status == http.StatusNotFound {
		// Create blob -> tree -> orphan commit -> ref.
		var blob struct {
			SHA string `json:"sha"`
		}
		if _, err := c.doJSON(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/%s/git/blobs", owner, name), map[string]any{
			"content":  content,
			"encoding": "utf-8",
		}, &blob); err != nil {
			return err
		}
		var tree struct {
			SHA string `json:"sha"`
		}
		if _, err := c.doJSON(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/%s/git/trees", owner, name), map[string]any{
			"tree": []map[string]any{{
				"path": filePath,
				"mode": "100644",
				"type": "blob",
				"sha":  blob.SHA,
			}},
		}, &tree); err != nil {
			return err
		}
		var commit struct {
			SHA string `json:"sha"`
		}
		if _, err := c.doJSON(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/%s/git/commits", owner, name), map[string]any{
			"message": commitMessage,
			"tree":    tree.SHA,
			"parents": []string{},
		}, &commit); err != nil {
			return err
		}
		_, err = c.doJSON(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/%s/git/refs", owner, name), map[string]any{
			"ref": "refs/heads/" + stateBranch,
			"sha": commit.SHA,
		}, nil)
		return err
	} else if err != nil {
		return err
	}

	// Branch exists: use Contents API to create or update filePath on agent-state.
	contentsPath := fmt.Sprintf("/repos/%s/%s/contents/%s", owner, name, strings.TrimLeft(filePath, "/"))
	var existing struct {
		SHA string `json:"sha"`
	}
	_, _ = c.doJSON(ctx, http.MethodGet, contentsPath+"?ref="+stateBranch, nil, &existing)

	payload := map[string]any{
		"message": commitMessage,
		"content": base64.StdEncoding.EncodeToString([]byte(content)),
		"branch":  stateBranch,
	}
	if existing.SHA != "" {
		payload["sha"] = existing.SHA
	}
	_, err = c.doJSON(ctx, http.MethodPut, contentsPath, payload, nil)
	return err
}
