package envfile

import (
	"bufio"
	"os"
	"path/filepath"
	"strings"
)

// LoadDefault loads .env files in precedence order (without overriding existing env vars):
// 1. Explicit envPath (if provided via --env)
// 2. ./.env in current directory
// 3. ~/.hydra.env
// 4. ~/.config/hydra/.env
func LoadDefault(explicitPath string) []string {
	var candidates []string
	if explicitPath != "" {
		candidates = append(candidates, ExpandHome(explicitPath))
	}
	candidates = append(candidates, ".env")
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		candidates = append(candidates,
			filepath.Join(home, ".hydra.env"),
			filepath.Join(home, ".config", "hydra", ".env"),
		)
	}

	var loaded []string
	for _, p := range candidates {
		if err := LoadFile(p); err == nil {
			loaded = append(loaded, p)
		}
	}
	return loaded
}

// LoadFile parses a KEY=VALUE .env file and sets any key not already present in the environment.
func LoadFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "export ") {
			line = strings.TrimSpace(strings.TrimPrefix(line, "export "))
		}
		eq := strings.IndexByte(line, '=')
		if eq <= 0 {
			continue
		}
		key := strings.TrimSpace(line[:eq])
		val := strings.TrimSpace(line[eq+1:])

		// Strip matching surrounding quotes; otherwise strip inline comments.
		if len(val) >= 2 && ((val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'')) {
			val = val[1 : len(val)-1]
		} else if idx := strings.Index(val, " #"); idx >= 0 {
			val = strings.TrimSpace(val[:idx])
		}

		if key != "" {
			if _, exists := os.LookupEnv(key); !exists {
				_ = os.Setenv(key, val)
			}
		}
	}
	return sc.Err()
}

// ExpandHome expands a leading "~/" to the current user's home directory.
func ExpandHome(p string) string {
	if p == "~" {
		if home, err := os.UserHomeDir(); err == nil {
			return home
		}
		return p
	}
	if strings.HasPrefix(p, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			return filepath.Join(home, p[2:])
		}
	}
	return p
}

// ExtractEnvFlag peeks at args for `--env <path>` or `--env=<path>` before flag.Parse
// so env defaults are loaded before FlagSet defaults are evaluated.
func ExtractEnvFlag(args []string) string {
	for i := 0; i < len(args); i++ {
		if args[i] == "--env" || args[i] == "-env" {
			if i+1 < len(args) {
				return args[i+1]
			}
		}
		if strings.HasPrefix(args[i], "--env=") {
			return strings.TrimPrefix(args[i], "--env=")
		}
		if strings.HasPrefix(args[i], "-env=") {
			return strings.TrimPrefix(args[i], "-env=")
		}
	}
	return ""
}
