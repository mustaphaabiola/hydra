package state

import (
	"encoding/json"
	"os"
	"path/filepath"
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
