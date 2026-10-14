package state

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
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

// DetectAdvertiseHost returns the machine's Tailscale IPv4 if available, else the first non-loopback IPv4, else 127.0.0.1.
func DetectAdvertiseHost() string {
	if out, err := exec.Command("tailscale", "ip", "-4").Output(); err == nil {
		for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
			ip := strings.TrimSpace(line)
			if net.ParseIP(ip) != nil {
				return ip
			}
		}
	}
	// Fallback: check local interfaces (including Tailscale 100.64.0.0/10 even if CLI isn't on PATH).
	var fallback string
	if addrs, err := net.InterfaceAddrs(); err == nil {
		for _, a := range addrs {
			ipNet, ok := a.(*net.IPNet)
			if !ok || ipNet.IP.IsLoopback() {
				continue
			}
			v4 := ipNet.IP.To4()
			if v4 == nil {
				continue
			}
			// Tailscale CGNAT range 100.64.0.0/10
			if v4[0] == 100 && v4[1] >= 64 && v4[1] <= 127 {
				return v4.String()
			}
			if fallback == "" {
				fallback = v4.String()
			}
		}
	}
	if fallback != "" {
		return fallback
	}
	return "127.0.0.1"
}

// ListenWithFallback tries preferredAddr; if that port is busy, binds an ephemeral free port on the same host.
func ListenWithFallback(preferredAddr string) (net.Listener, int, error) {
	ln, err := net.Listen("tcp", preferredAddr)
	if err != nil {
		host, _, splitErr := net.SplitHostPort(preferredAddr)
		if splitErr != nil {
			host = "0.0.0.0"
		}
		ln, err = net.Listen("tcp", net.JoinHostPort(host, "0"))
		if err != nil {
			return nil, 0, err
		}
	}
	tcpAddr := ln.Addr().(*net.TCPAddr)
	return ln, tcpAddr.Port, nil
}
