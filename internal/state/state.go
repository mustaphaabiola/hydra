package state

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// HubInfo is written by `hydra hub` to ~/.local/state/hydra/hub.json so local workers,
// remote workers (via scp or `hydra join`), and `hydra mcp` connect with zero manual config.
type HubInfo struct {
	HubURL   string `json:"hub_url"`             // Reachable over Tailscale/LAN (e.g. http://100.64.0.10:7337)
	LocalURL string `json:"local_url,omitempty"` // Loopback URL on the Hub machine
	Token    string `json:"token"`
	PID      int    `json:"pid,omitempty"`
}

func DefaultStateDir() string {
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		return filepath.Join(home, ".local", "state", "hydra")
	}
	return "./.hydra-state"
}

func HubInfoPath() string {
	return filepath.Join(DefaultStateDir(), "hub.json")
}

func DefaultDBPath() string {
	return filepath.Join(DefaultStateDir(), "hydra.db")
}

func DefaultWorkDir() string {
	return filepath.Join(DefaultStateDir(), "workspaces")
}

func SaveHubInfo(info HubInfo) error {
	p := HubInfoPath()
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return err
	}
	b, err := json.MarshalIndent(info, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(p, append(b, '\n'), 0o600)
}

func LoadHubInfo() (*HubInfo, error) {
	b, err := os.ReadFile(HubInfoPath())
	if err != nil {
		return nil, err
	}
	var info HubInfo
	if err := json.Unmarshal(b, &info); err != nil {
		return nil, err
	}
	return &info, nil
}

func GenerateToken() string {
	var b [24]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// EncodeJoinCode produces a compact copy-pasteable token for `hydra join <code>` on remote machines.
func EncodeJoinCode(info HubInfo) string {
	payload, _ := json.Marshal(HubInfo{HubURL: info.HubURL, Token: info.Token})
	return base64.RawURLEncoding.EncodeToString(payload)
}

// DecodeJoinCode decodes a join code produced by EncodeJoinCode.
func DecodeJoinCode(code string) (*HubInfo, error) {
	b, err := base64.RawURLEncoding.DecodeString(strings.TrimSpace(code))
	if err != nil {
		return nil, fmt.Errorf("invalid join code: %w", err)
	}
	var info HubInfo
	if err := json.Unmarshal(b, &info); err != nil {
		return nil, fmt.Errorf("invalid join payload: %w", err)
	}
	if info.HubURL == "" || info.Token == "" {
		return nil, fmt.Errorf("join code missing hub_url or token")
	}
	return &info, nil
}
