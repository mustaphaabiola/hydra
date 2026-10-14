package logging

import (
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"

	"github.com/mustaphaabiola/hydra/internal/envfile"
)

// DefaultLogDir returns ~/.local/state/hydra (or ./logs if home dir is unavailable).
func DefaultLogDir() string {
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		return filepath.Join(home, ".local", "state", "hydra")
	}
	return "./logs"
}

// Open returns a logger writing to logFilePath (or stderr if logFilePath == "-"),
// the resolved path, and a close function.
func Open(logFilePath, defaultName string) (*log.Logger, string, func(), error) {
	if logFilePath == "-" {
		return log.New(os.Stderr, "", log.LstdFlags|log.LUTC), "stderr", func() {}, nil
	}
	if logFilePath == "" {
		logFilePath = filepath.Join(DefaultLogDir(), defaultName)
	} else {
		logFilePath = envfile.ExpandHome(logFilePath)
	}

	if err := os.MkdirAll(filepath.Dir(logFilePath), 0o700); err != nil {
		return nil, "", nil, fmt.Errorf("create log dir: %w", err)
	}
	f, err := os.OpenFile(logFilePath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, "", nil, fmt.Errorf("open log file %s: %w", logFilePath, err)
	}

	logger := log.New(f, "", log.LstdFlags|log.LUTC)
	return logger, logFilePath, func() { _ = f.Close() }, nil
}

// Tail reads the last n lines from path (or whole file if smaller) and writes to out.
func Tail(path string, out io.Writer) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	_, err = out.Write(b)
	return err
}
