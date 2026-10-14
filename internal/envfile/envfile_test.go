package envfile

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadFilePrecedenceAndParsing(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, ".env")
	content := `
# Comment line
HYDRA_TEST_A=hello
export HYDRA_TEST_B="quoted value"
HYDRA_TEST_C='single quoted'
HYDRA_TEST_D=bare # inline comment
HYDRA_TEST_EXISTING=from-file
`
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatalf("write .env: %v", err)
	}
	t.Setenv("HYDRA_TEST_EXISTING", "from-shell")
	for _, k := range []string{"HYDRA_TEST_A", "HYDRA_TEST_B", "HYDRA_TEST_C", "HYDRA_TEST_D"} {
		_ = os.Unsetenv(k)
		defer os.Unsetenv(k)
	}

	if err := LoadFile(p); err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	if got := os.Getenv("HYDRA_TEST_A"); got != "hello" {
		t.Fatalf("A: got %q", got)
	}
	if got := os.Getenv("HYDRA_TEST_B"); got != "quoted value" {
		t.Fatalf("B: got %q", got)
	}
	if got := os.Getenv("HYDRA_TEST_C"); got != "single quoted" {
		t.Fatalf("C: got %q", got)
	}
	if got := os.Getenv("HYDRA_TEST_D"); got != "bare" {
		t.Fatalf("D: got %q", got)
	}
	if got := os.Getenv("HYDRA_TEST_EXISTING"); got != "from-shell" {
		t.Fatalf("shell env should not be overwritten, got %q", got)
	}
}
