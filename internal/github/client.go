package github

import (
	"context"
	"fmt"
	"net/http"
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

// CIResult summarizes GitHub Actions check runs and commit statuses (FR-14).
type CIResult struct {
	State          string   `json:"state"` // "success", "failure", "pending", "none"
	Summary        string   `json:"summary"`
	FailedChecks   []string `json:"failed_checks,omitempty"`
	TotalChecks    int      `json:"total_checks"`
	CompletedCount int      `json:"completed_count"`
}

// DeploymentResult summarizes the latest GitHub Deployment status for a merged commit SHA.
type DeploymentResult struct {
	State       string `json:"state"` // "success", "failure", "error", "pending", "in_progress", "queued", "none"
	Environment string `json:"environment,omitempty"`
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
