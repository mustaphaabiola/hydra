package driver

import (
	"encoding/json"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/mustaphaabiola/hydra/internal/protocol"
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

// ParseReviewResult extracts a structured ReviewResult from reviewer output (FR-19).
func ParseReviewResult(text string) *protocol.ReviewResult {
	// 1. Try fenced JSON block first.
	matches := reJSONBlk.FindAllStringSubmatch(text, -1)
	for i := len(matches) - 1; i >= 0; i-- {
		var r protocol.ReviewResult
		if json.Unmarshal([]byte(matches[i][1]), &r) == nil &&
			(r.Verdict == protocol.VerdictApproved || r.Verdict == protocol.VerdictChangesRequested) {
			return &r
		}
	}
	// 2. Try raw JSON object in text.
	if idx := strings.LastIndex(text, `{"verdict"`); idx >= 0 {
		var r protocol.ReviewResult
		if json.Unmarshal([]byte(text[idx:]), &r) == nil &&
			(r.Verdict == protocol.VerdictApproved || r.Verdict == protocol.VerdictChangesRequested) {
			return &r
		}
	}
	// 3. Fail closed: require an explicit structured JSON verdict (no keyword substring fallback).
	return &protocol.ReviewResult{
		Verdict: protocol.VerdictChangesRequested,
		Summary: "Reviewer did not emit a structured JSON verdict:\n" + strings.TrimSpace(text),
	}
}

// ExtractStructuredJSON extracts the last valid fenced JSON block (or raw JSON object) from agent output.
func ExtractStructuredJSON(text string) string {
	matches := reJSONBlk.FindAllStringSubmatch(text, -1)
	for i := len(matches) - 1; i >= 0; i-- {
		cand := strings.TrimSpace(matches[i][1])
		if json.Valid([]byte(cand)) {
			return cand
		}
	}
	trimmed := strings.TrimSpace(text)
	if strings.HasPrefix(trimmed, "{") && json.Valid([]byte(trimmed)) {
		return trimmed
	}
	if start := strings.LastIndex(trimmed, "{"); start >= 0 {
		cand := trimmed[start:]
		if json.Valid([]byte(cand)) {
			return cand
		}
	}
	return ""
}

// EstimateTokenCostUSD estimates USD spend from token counts using configurable env pricing
// (HYDRA_<PROVIDER>_INPUT_PRICE_PER_M / HYDRA_<PROVIDER>_OUTPUT_PRICE_PER_M or global HYDRA_*_PRICE_PER_M).
func EstimateTokenCostUSD(provider string, inputTokens, outputTokens int64) float64 {
	if inputTokens <= 0 && outputTokens <= 0 {
		return 0
	}
	inPerM, outPerM := 2.0, 8.0
	switch strings.ToLower(strings.TrimSpace(provider)) {
	case "agy":
		inPerM, outPerM = 1.5, 6.0
	case "claude":
		inPerM, outPerM = 3.0, 15.0
	case "codex":
		inPerM, outPerM = 2.0, 8.0
	}
	prov := strings.ToUpper(strings.TrimSpace(provider))
	if v := envFloat("HYDRA_"+prov+"_INPUT_PRICE_PER_M", envFloat("HYDRA_INPUT_PRICE_PER_M", 0)); v > 0 {
		inPerM = v
	}
	if v := envFloat("HYDRA_"+prov+"_OUTPUT_PRICE_PER_M", envFloat("HYDRA_OUTPUT_PRICE_PER_M", 0)); v > 0 {
		outPerM = v
	}
	return (float64(inputTokens)/1_000_000.0)*inPerM + (float64(outputTokens)/1_000_000.0)*outPerM
}

func envFloat(key string, fallback float64) float64 {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	if v, err := strconv.ParseFloat(raw, 64); err == nil {
		return v
	}
	return fallback
}
