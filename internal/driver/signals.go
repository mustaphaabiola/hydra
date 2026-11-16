package driver

import (
	"regexp"
	"strconv"
	"strings"
	"time"
)

var (
	reCooldown = regexp.MustCompile(`(?i)(rate[_ -]?limit[_ -]?(exceeded|reached|error|hit)|\bhttp[/\s]*429\b|\bstatus[:\s=]+429\b|\berror[:\s=]+429\b|too many requests|quota exceeded|out of quota|no quota|insufficient[_ ]quota|usage limit( reached| exceeded)?|hit your (usage |rate )?limit|credit balance (is )?too low|insufficient credit balance|api[_ ]overloaded|server[_ ]overloaded|\b529\b.*overloaded|try again in \d+)`)
	reBenign   = regexp.MustCompile(`(?i)(^---\s*(FAIL|PASS):|^\s*(ok|\?)\s+\S+|go test|testing\.go:)`)
	reRetrySec = regexp.MustCompile(`(?i)retry[_ -]?after[:\s=]+(\d+)`)
	reRetryMin = regexp.MustCompile(`(?i)try again in\s+(\d+)\s*(min|minute|minutes|m|sec|second|seconds|s)`)
	reNeedsInp = regexp.MustCompile(`(?i)(HYDRA_NEEDS_INPUT:|please clarify|could you clarify|which option would you like|need your input before)`)
	reJSONBlk  = regexp.MustCompile("(?s)```(?:json)?\\s*(\\{.*?\\})\\s*```")
)

// DetectCooldown inspects agent error/stderr output for OAuth rate-limit / quota exhaustion (FR-07, FR-11).
func DetectCooldown(text string) (bool, *time.Time) {
	if reBenign.MatchString(strings.TrimSpace(text)) {
		return false, nil
	}
	if !reCooldown.MatchString(text) {
		return false, nil
	}
	now := time.Now().UTC()
	if m := reRetrySec.FindStringSubmatch(text); len(m) == 2 {
		if sec, err := strconv.Atoi(m[1]); err == nil && sec > 0 {
			t := now.Add(time.Duration(sec) * time.Second)
			return true, &t
		}
	}
	if m := reRetryMin.FindStringSubmatch(text); len(m) == 3 {
		if val, err := strconv.Atoi(m[1]); err == nil && val > 0 {
			unit := strings.ToLower(m[2])
			d := time.Duration(val) * time.Second
			if strings.HasPrefix(unit, "m") {
				d = time.Duration(val) * time.Minute
			}
			t := now.Add(d)
			return true, &t
		}
	}
	t := now.Add(5 * time.Minute)
	return true, &t
}

// DetectNeedsInput checks if the agent is blocked asking a clarifying question (FR-11).
func DetectNeedsInput(text string) bool {
	return reNeedsInp.MatchString(text)
}
