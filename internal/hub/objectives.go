package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mustaphaabiola/hydra/internal/github"
	"github.com/mustaphaabiola/hydra/internal/protocol"
	"github.com/mustaphaabiola/hydra/internal/store"
)

// DeploymentEvidence captures verified post-merge deployment status for an objective release.
type DeploymentEvidence struct {
	Verified    bool   `json:"verified"`
	Pending     bool   `json:"pending"`
	Failed      bool   `json:"failed"`
	Unsupported bool   `json:"unsupported"`
	WorkerName  string `json:"worker_name,omitempty"`
	Environment string `json:"environment,omitempty"`
	SHA         string `json:"sha,omitempty"`
	Summary     string `json:"summary,omitempty"`
}

// DeploymentVerifier validates that a merged SHA is actually live in the target environment
// (e.g. Cloudflare Worker + environment + SHA + read-only HTTP smoke checks).
type DeploymentVerifier interface {
	VerifyDeployment(ctx context.Context, policy protocol.DeploymentPolicy, repo, mergeSHA string) (*DeploymentEvidence, error)
}

func (s *Server) registerObjectiveRoutes(mux *http.ServeMux) {
	mux.Handle("/api/v1/objectives", s.requireAuth(http.HandlerFunc(s.handleObjectives)))
	mux.Handle("/api/v1/objectives/", s.requireAuth(http.HandlerFunc(s.handleObjectiveSubroutes)))
}

func (s *Server) now() time.Time {
	if s.cfg.Clock != nil {
		return s.cfg.Clock().UTC()
	}
	return time.Now().UTC()
}

// --- HTTP Handlers ---

func (s *Server) handleObjectives(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		objs, err := s.store.ListObjectives(r.Context())
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"objectives": objs})

	case http.MethodPost:
		var req protocol.CreateObjectiveRequest
		if err := readJSON(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		s.applyRepoDefaults(r.Context(), &req.Repo, &req.RepoURL, &req.BaseBranch)
		if req.BaseBranch == "" {
			req.BaseBranch = "main"
		}
		if req.Profile == "" {
			req.Profile = protocol.ObjectiveProfileGeneral
		}
		if req.ReviewPolicy == "" {
			req.ReviewPolicy = protocol.ReviewPolicyAdaptive
		}
		if req.MergePolicy == "" {
			if req.AutoMerge {
				req.MergePolicy = protocol.MergePolicyAutoMerge
			} else {
				req.MergePolicy = protocol.MergePolicyPROnly
			}
		}

		// Read-only dry run: compute resolved topology, policies, and warnings without mutating SQLite.
		if req.DryRun {
			topo := s.resolveTopology(r.Context(), req.RequiredTags, req.ReviewPolicy)
			var warnings []string
			if topo.EligibleWorkers == 0 {
				warnings = append(warnings, "no eligible workers currently online; objective will persist and wait for capacity")
			}
			if req.MergePolicy == protocol.MergePolicyAutoMerge && s.gh == nil {
				warnings = append(warnings, "auto_merge requested but Hub has no GitHub client configured")
			}
			if req.DeploymentPolicy.Required && req.DeploymentPolicy.Provider == "cloudflare" && s.cfg.DeploymentVerifier == nil && len(req.DeploymentPolicy.SmokeURLs) == 0 {
				warnings = append(warnings, "cloudflare deployment verification requires a DeploymentVerifier or smoke_urls")
			}
			writeJSON(w, http.StatusOK, protocol.ObjectiveDryRunResponse{
				DryRun:           true,
				Profile:          req.Profile,
				Repo:             req.Repo,
				BaseBranch:       req.BaseBranch,
				BriefDigest:      store.DigestBrief(req.BriefContent),
				ReviewPolicy:     req.ReviewPolicy,
				MergePolicy:      req.MergePolicy,
				MandatoryChecks:  req.MandatoryChecks,
				DeploymentPolicy: req.DeploymentPolicy,
				Budget:           req.Budget,
				Topology:         topo,
				Warnings:         warnings,
			})
			return
		}

		obj, created, err := s.store.CreateObjective(r.Context(), req)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		topo := s.resolveTopology(r.Context(), obj.RequiredTags, obj.ReviewPolicy)
		status := http.StatusCreated
		if !created {
			status = http.StatusOK
		}
		s.notifySSE("objective_created")
		writeJSON(w, status, map[string]any{
			"objective": obj,
			"created":   created,
			"topology":  topo,
		})

	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

func (s *Server) handleObjectiveSubroutes(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/api/v1/objectives/")
	parts := strings.Split(strings.Trim(trimmed, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "objective id required"})
		return
	}
	objID := parts[0]
	action := ""
	if len(parts) > 1 {
		action = parts[1]
	}

	switch action {
	case "":
		if r.Method != http.MethodGet {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		obj, err := s.store.GetObjective(r.Context(), objID)
		if err != nil {
			st := http.StatusInternalServerError
			if errors.Is(err, store.ErrNotFound) {
				st = http.StatusNotFound
			}
			writeJSON(w, st, map[string]string{"error": err.Error()})
			return
		}
		findings, _ := s.store.ListObjectiveFindings(r.Context(), objID)
		audits, _ := s.store.ListObjectiveAudits(r.Context(), objID)
		tasks, _ := s.store.ListObjectiveTasks(r.Context(), objID)
		topo := s.resolveTopology(r.Context(), obj.RequiredTags, obj.ReviewPolicy)
		writeJSON(w, http.StatusOK, protocol.ObjectiveStatusResponse{
			Objective: obj,
			Findings:  findings,
			Audits:    audits,
			Tasks:     tasks,
			Topology:  topo,
		})

	case "events":
		if r.Method != http.MethodGet {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		var afterID int64
		if raw := r.URL.Query().Get("after_id"); raw != "" {
			afterID, _ = strconv.ParseInt(raw, 10, 64)
		}
		events, err := s.store.ListObjectiveEvents(r.Context(), objID, afterID)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"events": events})

	case "pause":
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		var body struct {
			Reason string `json:"reason"`
		}
		_ = readJSON(r, &body)
		obj, err := s.store.PauseObjective(r.Context(), objID, "commander", body.Reason)
		if err != nil {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, obj)

	case "resume":
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		obj, err := s.store.ResumeObjective(r.Context(), objID, "commander")
		if err != nil {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		s.broadcastWS(protocol.WSTypeWake, map[string]string{"objective_id": obj.ID, "reason": "objective_resumed"})
		writeJSON(w, http.StatusOK, obj)

	case "steer":
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		var req protocol.SteerObjectiveRequest
		if err := readJSON(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		obj, err := s.store.SteerObjective(r.Context(), objID, req.Sender, req.Message)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, obj)

	case "cancel":
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		var body struct {
			Reason string `json:"reason"`
		}
		_ = readJSON(r, &body)
		obj, err := s.store.CancelObjective(r.Context(), objID, "commander", body.Reason)
		if err != nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		// Cancel all non-terminal child tasks and interrupt their assigned workers.
		if tasks, err := s.store.ListObjectiveTasks(r.Context(), objID); err == nil {
			for _, t := range tasks {
				if t.State.IsTerminal() {
					continue
				}
				assigned := t.AssignedWorkerID
				_ = s.store.ReleaseFiles(r.Context(), t.ID, nil)
				_, _ = s.store.TransitionTask(r.Context(), t.ID, protocol.TaskStateCancelled, "objective-cancel", "parent objective cancelled")
				if assigned != "" {
					s.pushToWorker(assigned, protocol.WSTypeCancel, map[string]string{"task_id": t.ID})
				}
			}
		}
		writeJSON(w, http.StatusOK, obj)

	default:
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown objective action"})
	}
}

// --- Runtime Topology & Reviewer Policy Selection ---

func workerMatchesTags(w protocol.Worker, required []string) bool {
	if len(required) == 0 {
		return true
	}
	set := make(map[string]struct{})
	for _, t := range w.Tags {
		set[strings.ToLower(strings.TrimSpace(t))] = struct{}{}
	}
	for _, c := range w.SupportedCLIs {
		set[strings.ToLower(strings.TrimSpace(c))] = struct{}{}
	}
	if w.ID != "" {
		set[strings.ToLower(w.ID)] = struct{}{}
	}
	if w.Hostname != "" {
		h := w.Hostname
		if i := strings.IndexByte(h, '.'); i > 0 {
			h = h[:i]
		}
		set[strings.ToLower(h)] = struct{}{}
	}
	for _, r := range required {
		if _, ok := set[strings.ToLower(strings.TrimSpace(r))]; !ok {
			return false
		}
	}
	return true
}

func workerHasCap(w protocol.Worker, capName string) bool {
	for _, c := range w.Capabilities {
		if strings.EqualFold(c, capName) {
			return true
		}
	}
	return false
}

func workerProvider(w protocol.Worker) string {
	if len(w.SupportedCLIs) > 0 {
		return strings.ToLower(strings.TrimSpace(w.SupportedCLIs[0]))
	}
	return ""
}

func (s *Server) workerEligibleNow(w protocol.Worker, required []string) bool {
	if w.Status == protocol.WorkerStatusOffline || w.Status == protocol.WorkerStatusPaused {
		return false
	}
	if w.Status == protocol.WorkerStatusCooldown && w.CooldownUntil != nil && w.CooldownUntil.After(s.now()) {
		return false
	}
	if w.MaxSpendUSD > 0 && w.SpentUSD >= w.MaxSpendUSD {
		return false
	}
	if w.MaxTokens > 0 && (w.InputTokens+w.OutputTokens) >= w.MaxTokens {
		return false
	}
	return workerMatchesTags(w, required)
}

func (s *Server) resolveTopology(ctx context.Context, requiredTags []string, policy protocol.ReviewPolicy) protocol.ObjectiveTopologySummary {
	workers, _ := s.store.ListWorkers(ctx)
	provSet := map[string]bool{}
	var eligible []protocol.Worker
	totalSlots := 0
	nativeOK := false
	for _, w := range workers {
		if s.workerEligibleNow(w, requiredTags) {
			eligible = append(eligible, w)
			slots := w.MaxSlots
			if slots <= 0 {
				slots = 1
			}
			totalSlots += slots
			if p := workerProvider(w); p != "" {
				provSet[p] = true
			}
			if workerHasCap(w, "native_subagent") {
				nativeOK = true
			}
		}
	}
	provs := make([]string, 0, len(provSet))
	for p := range provSet {
		provs = append(provs, p)
	}
	sort.Strings(provs)

	topo := protocol.ObjectiveTopologySummary{
		RegisteredWorkers: len(workers),
		EligibleWorkers:   len(eligible),
		Providers:         provs,
		TotalSlots:        totalSlots,
		NativeSubagentOK:  nativeOK,
	}

	switch policy {
	case protocol.ReviewPolicyHumanApproval:
		topo.SelectedReviewPath = protocol.ReviewMethodHumanApproval
		topo.Notes = append(topo.Notes, "strict human approval required; will not auto-relax")
	case protocol.ReviewPolicyDistinctProvider:
		if len(provs) >= 2 {
			topo.SelectedReviewPath = protocol.ReviewMethodDistinctWorker
		} else {
			topo.SelectedReviewPath = protocol.ReviewMethodWaitingForReviewer
			topo.Notes = append(topo.Notes, "strict distinct_provider policy requires >=2 providers; will wait if unavailable")
		}
	case protocol.ReviewPolicyDistinctWorker:
		if len(eligible) >= 2 {
			topo.SelectedReviewPath = protocol.ReviewMethodDistinctWorker
		} else {
			topo.SelectedReviewPath = protocol.ReviewMethodWaitingForReviewer
			topo.Notes = append(topo.Notes, "strict distinct_worker policy requires >=2 workers; will wait if unavailable")
		}
	default: // adaptive
		if len(eligible) >= 2 {
			topo.SelectedReviewPath = protocol.ReviewMethodDistinctWorker
			if nativeOK {
				topo.FallbackPath = protocol.ReviewMethodNativeSubagent
			} else {
				topo.FallbackPath = protocol.ReviewMethodFreshThread
			}
		} else if len(eligible) == 1 {
			if nativeOK && (eligible[0].MaxSlots > 1 || eligible[0].Status == protocol.WorkerStatusOnline) {
				topo.SelectedReviewPath = protocol.ReviewMethodNativeSubagent
				topo.FallbackPath = protocol.ReviewMethodFreshThread
			} else {
				topo.SelectedReviewPath = protocol.ReviewMethodFreshThread
			}
			topo.Notes = append(topo.Notes, "single-worker topology: same-account isolated review gives context separation only, not cross-provider independence")
		} else {
			topo.SelectedReviewPath = protocol.ReviewMethodWaitingForReviewer
			topo.Notes = append(topo.Notes, "no eligible worker online; objective will wait until capacity returns")
		}
	}
	return topo
}

// selectReviewerForTask evaluates the task's review policy against live fleet capacity and sets
// ReviewMethod + AllowedReviewerID on the task without ever relaxing strict policies.
func (s *Server) selectReviewerForTask(ctx context.Context, task *protocol.Task, reviewWaitSec int) (protocol.ReviewMethod, string, string) {
	workers, _ := s.store.ListWorkers(ctx)
	reqTags := task.ActiveRequiredTags()
	policy := protocol.ReviewPolicy(task.ReviewPolicy)
	if policy == "" {
		// Preserve legacy default: strict distinct worker exclusion for non-objective tasks.
		policy = protocol.ReviewPolicyDistinctWorker
	}

	if policy == protocol.ReviewPolicyHumanApproval {
		return protocol.ReviewMethodHumanApproval, "", "waiting for human approval"
	}

	var implWorker *protocol.Worker
	for i := range workers {
		if workers[i].ID == task.ImplementedByWorkerID {
			implWorker = &workers[i]
			break
		}
	}
	implProv := ""
	if implWorker != nil {
		implProv = workerProvider(*implWorker)
	}

	var distinctIdleCross []protocol.Worker
	var distinctIdleSame []protocol.Worker
	var registeredOther int
	var sameWorker *protocol.Worker

	for i := range workers {
		w := workers[i]
		if w.ID == task.ImplementedByWorkerID {
			if s.workerEligibleNow(w, reqTags) {
				ww := w
				sameWorker = &ww
			}
			continue
		}
		if workerMatchesTags(w, reqTags) && w.Status != protocol.WorkerStatusOffline && w.Status != protocol.WorkerStatusPaused {
			registeredOther++
		}
		if !s.workerEligibleNow(w, reqTags) {
			continue
		}
		if w.Status != protocol.WorkerStatusOnline {
			continue
		}
		if implProv != "" && workerProvider(w) != "" && !strings.EqualFold(workerProvider(w), implProv) {
			distinctIdleCross = append(distinctIdleCross, w)
		} else {
			distinctIdleSame = append(distinctIdleSame, w)
		}
	}

	// 1. Prefer a different eligible worker (preferring another provider when available).
	if len(distinctIdleCross) > 0 {
		return protocol.ReviewMethodDistinctWorker, distinctIdleCross[0].ID, ""
	}
	if policy == protocol.ReviewPolicyDistinctProvider {
		return protocol.ReviewMethodWaitingForReviewer, "", "waiting for an eligible reviewer from a distinct provider"
	}
	if len(distinctIdleSame) > 0 {
		return protocol.ReviewMethodDistinctWorker, distinctIdleSame[0].ID, ""
	}
	if policy == protocol.ReviewPolicyDistinctWorker {
		return protocol.ReviewMethodWaitingForReviewer, "", "waiting for a distinct eligible reviewer worker"
	}

	// 2. Adaptive policy: if another eligible worker IS registered (just busy), wait up to reviewWaitSec.
	// If NO second worker is registered, fall back immediately without waiting!
	if registeredOther > 0 && reviewWaitSec > 0 {
		if s.now().Sub(task.UpdatedAt) < time.Duration(reviewWaitSec)*time.Second {
			return protocol.ReviewMethodWaitingForReviewer, "", "waiting briefly for busy distinct reviewer worker"
		}
	}

	// 3. Single-worker adaptive fallback: native_subagent if supported & available, else fresh_thread.
	if sameWorker != nil {
		if workerHasCap(*sameWorker, "native_subagent") && (sameWorker.MaxSlots > 1 || sameWorker.Status == protocol.WorkerStatusOnline) {
			return protocol.ReviewMethodNativeSubagent, sameWorker.ID, ""
		}
		return protocol.ReviewMethodFreshThread, sameWorker.ID, ""
	}

	return protocol.ReviewMethodWaitingForReviewer, "", "no eligible reviewer worker available"
}

// --- Mandatory CI & Deployment Verification ---

// evaluateMandatoryChecks strictly validates all configured mandatory job names on expectedSHA.
// Missing, skipped, neutral, stale, or cancelled mandatory checks cannot authorise a merge.
func evaluateMandatoryChecks(ci *github.CIResult, expectedSHA string, mandatory []string) (state string, summary string) {
	if ci == nil {
		return "pending", "CI status unavailable"
	}
	if len(mandatory) == 0 {
		return ci.State, ci.Summary
	}
	if len(ci.CheckRuns) == 0 {
		return "pending", fmt.Sprintf("waiting for mandatory checks: %s", strings.Join(mandatory, ", "))
	}

	byName := make(map[string]github.CheckRunInfo, len(ci.CheckRuns))
	for _, cr := range ci.CheckRuns {
		prev, exists := byName[cr.Name]
		if !exists || cr.CompletedAt.After(prev.CompletedAt) {
			byName[cr.Name] = cr
		}
	}

	var missing, pending, failed []string
	for _, req := range mandatory {
		cr, ok := byName[req]
		if !ok {
			missing = append(missing, req)
			continue
		}
		if expectedSHA != "" && cr.HeadSHA != "" && cr.HeadSHA != expectedSHA {
			failed = append(failed, fmt.Sprintf("%s (stale SHA %s != %s)", req, cr.HeadSHA, expectedSHA))
			continue
		}
		if cr.Status != "completed" {
			pending = append(pending, req)
			continue
		}
		if cr.Conclusion != "success" {
			failed = append(failed, fmt.Sprintf("%s (%s)", req, cr.Conclusion))
		}
	}

	if len(failed) > 0 {
		return "failure", "mandatory checks failed: " + strings.Join(failed, "; ")
	}
	if len(missing) > 0 || len(pending) > 0 {
		parts := []string{}
		if len(missing) > 0 {
			parts = append(parts, "missing: "+strings.Join(missing, ", "))
		}
		if len(pending) > 0 {
			parts = append(parts, "pending: "+strings.Join(pending, ", "))
		}
		return "pending", "mandatory checks incomplete (" + strings.Join(parts, "; ") + ")"
	}
	return "success", fmt.Sprintf("all %d mandatory checks passed on %s", len(mandatory), expectedSHA)
}

func (s *Server) verifyObjectiveDeployment(ctx context.Context, obj *protocol.Objective, mergeSHA string) (*DeploymentEvidence, error) {
	pol := obj.DeploymentPolicy
	if !pol.Required {
		return &DeploymentEvidence{Verified: true, SHA: mergeSHA, Summary: "deployment verification not required"}, nil
	}
	if s.cfg.DeploymentVerifier != nil {
		return s.cfg.DeploymentVerifier.VerifyDeployment(ctx, pol, obj.Repo, mergeSHA)
	}
	// Default verification using GitHub DeploymentMonitor + optional read-only HTTP smoke checks.
	if dm, ok := s.gh.(github.DeploymentMonitor); ok && s.gh != nil && obj.Repo != "" {
		res, err := dm.GetDeploymentStatus(ctx, obj.Repo, mergeSHA)
		if err != nil {
			return &DeploymentEvidence{Pending: true, SHA: mergeSHA, Summary: "deployment lookup error: " + err.Error()}, nil
		}
		if res == nil || res.State == "none" || res.State == "pending" || res.State == "in_progress" || res.State == "queued" {
			st := "none"
			if res != nil {
				st = res.State
			}
			return &DeploymentEvidence{Pending: true, SHA: mergeSHA, Summary: "deployment " + st}, nil
		}
		if res.State == "failure" || res.State == "error" {
			return &DeploymentEvidence{Failed: true, SHA: mergeSHA, Environment: res.Environment, Summary: res.Description}, nil
		}
		if pol.Environment != "" && res.Environment != "" && !strings.EqualFold(pol.Environment, res.Environment) {
			return &DeploymentEvidence{Pending: true, SHA: mergeSHA, Summary: fmt.Sprintf("deployment environment %q != required %q", res.Environment, pol.Environment)}, nil
		}
		if pol.Provider == "cloudflare" {
			if pol.WorkerName != "" && res.WorkerName != "" && !strings.EqualFold(pol.WorkerName, res.WorkerName) {
				return &DeploymentEvidence{Pending: true, SHA: mergeSHA, Summary: fmt.Sprintf("cloudflare worker %q != required %q", res.WorkerName, pol.WorkerName)}, nil
			}
			if res.SHA != "" && res.SHA != mergeSHA {
				return &DeploymentEvidence{Pending: true, SHA: mergeSHA, Summary: fmt.Sprintf("deployment SHA %q != merge SHA %q", res.SHA, mergeSHA)}, nil
			}
			if res.WorkerName == "" && len(pol.SmokeURLs) == 0 {
				return &DeploymentEvidence{Unsupported: true, SHA: mergeSHA, Summary: "cloudflare deployment evidence missing worker identity and smoke_urls"}, nil
			}
		}
		// Run configured read-only HTTP GET smoke checks.
		hc := &http.Client{Timeout: 10 * time.Second}
		for _, u := range pol.SmokeURLs {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
			if err != nil {
				return &DeploymentEvidence{Failed: true, SHA: mergeSHA, Summary: "invalid smoke URL: " + err.Error()}, nil
			}
			resp, err := hc.Do(req)
			if err != nil {
				return &DeploymentEvidence{Failed: true, SHA: mergeSHA, Summary: fmt.Sprintf("smoke check %s failed: %v", u, err)}, nil
			}
			_ = resp.Body.Close()
			if resp.StatusCode < 200 || resp.StatusCode >= 300 {
				return &DeploymentEvidence{Failed: true, SHA: mergeSHA, Summary: fmt.Sprintf("smoke check %s returned HTTP %d", u, resp.StatusCode)}, nil
			}
		}
		return &DeploymentEvidence{
			Verified:    true,
			SHA:         mergeSHA,
			Environment: res.Environment,
			WorkerName:  nonEmpty(res.WorkerName, pol.WorkerName),
			Summary:     nonEmpty(res.Description, "deployment and smoke checks verified"),
		}, nil
	}
	return &DeploymentEvidence{Unsupported: true, SHA: mergeSHA, Summary: "deployment verification required but no DeploymentVerifier or GitHub DeploymentMonitor configured"}, nil
}

// --- Scheduler Integration: Reconcile Reviewers & Durable Objectives ---

func (s *Server) reconcileObjectives(ctx context.Context) {
	// 1. Evaluate runtime reviewer selection for any REVIEW tasks with an objective or review policy.
	s.reconcileReviewAssignments(ctx)

	// 2. Advance every active durable objective.
	objs, err := s.store.ListObjectives(ctx)
	if err != nil {
		return
	}
	// Track which repo+base pairs currently hold the merge/release lock so concurrent objectives
	// cannot independently merge conflicting changes.
	mergeLocked := make(map[string]string) // "repo@base" -> objectiveID
	for _, o := range objs {
		if o.State == protocol.ObjectiveStateVerifying && o.Repo != "" {
			mergeLocked[o.Repo+"@"+o.BaseBranch] = o.ID
		}
	}

	for i := range objs {
		o := objs[i]
		if o.State.IsTerminal() || o.State == protocol.ObjectiveStatePaused || o.State == protocol.ObjectiveStateBlocked {
			continue
		}
		s.stepObjective(ctx, &o, mergeLocked)
	}
}

func (s *Server) reconcileReviewAssignments(ctx context.Context) {
	tasks, err := s.store.ListTasks(ctx)
	if err != nil {
		return
	}
	for i := range tasks {
		t := tasks[i]
		if t.State != protocol.TaskStateReview || t.AssignedWorkerID != "" {
			continue
		}
		if t.ReviewPolicy == "" && t.ObjectiveID == "" {
			continue
		}
		waitSec := 30
		if t.ObjectiveID != "" {
			if obj, err := s.store.GetObjective(ctx, t.ObjectiveID); err == nil {
				if obj.State == protocol.ObjectiveStatePaused || obj.State == protocol.ObjectiveStateCancelled || obj.State == protocol.ObjectiveStateBlocked {
					continue
				}
				waitSec = obj.ReviewWaitSeconds
			}
		}
		method, allowedID, waitReason := s.selectReviewerForTask(ctx, &t, waitSec)
		methodStr := string(method)
		if methodStr != t.ReviewMethod || allowedID != t.AllowedReviewerID {
			upd := store.TaskUpdate{
				ReviewMethod:      &methodStr,
				AllowedReviewerID: &allowedID,
			}
			ro := true
			upd.ReadOnly = &ro
			if t.LastCommitSHA != "" && t.PinnedSHA != t.LastCommitSHA {
				sha := t.LastCommitSHA
				upd.PinnedSHA = &sha
			}
			_, _ = s.store.UpdateTaskFields(ctx, t.ID, upd)
			_ = s.store.AppendEvent(ctx, t.ID, "REVIEWER_SELECTED", "hub", fmt.Sprintf("method=%s allowed=%s reason=%s", methodStr, allowedID, waitReason))
			if allowedID != "" {
				s.pushToWorker(allowedID, protocol.WSTypeWake, map[string]string{"task_id": t.ID, "reason": "review_assigned"})
			}
		}
	}
}

func (s *Server) stepObjective(ctx context.Context, o *protocol.Objective, mergeLocked map[string]string) {
	// Re-fetch latest state to guard against concurrent cancellation/pause/steer.
	fresh, err := s.store.GetObjective(ctx, o.ID)
	if err != nil || fresh.State.IsTerminal() || fresh.State == protocol.ObjectiveStatePaused || fresh.State == protocol.ObjectiveStateBlocked {
		return
	}
	*o = *fresh

	// Check objective budgets before taking any new action.
	if reason := checkObjectiveBudget(o); reason != "" {
		o.State = protocol.ObjectiveStateBlocked
		o.Blocker = reason
		o.WaitReason = ""
		o.NextAction = "blocked"
		_ = s.store.SaveObjective(ctx, o)
		_ = s.store.AppendObjectiveEvent(ctx, o.ID, o.Revision, "OBJECTIVE_BLOCKED", "hub", reason)
		return
	}

	// If in VERIFYING (post-merge deployment & checks verification), reconcile deployment first.
	if o.State == protocol.ObjectiveStateVerifying {
		s.reconcileObjectiveDeployment(ctx, o)
		return
	}

	tasks, err := s.store.ListObjectiveTasks(ctx, o.ID)
	if err != nil {
		return
	}

	// Reconcile active/in-flight child tasks.
	var activeIDs []string
	var approvedImplTasks []protocol.Task
	var completedReadOnlyTasks []protocol.Task
	var failedOrBlockedTasks []protocol.Task

	for _, t := range tasks {
		if t.State == protocol.TaskStateCancelled {
			continue
		}
		stage := t.ActiveStage()
		isReadOnlyStage := stage != nil && (stage.Kind == protocol.StageAudit || stage.Kind == protocol.StagePlan)

		switch t.State {
		case protocol.TaskStateQueued, protocol.TaskStateLeased, protocol.TaskStateRunning, protocol.TaskStateCIPending, protocol.TaskStateReview, protocol.TaskStateAddressingFeedback:
			activeIDs = append(activeIDs, t.ID)
		case protocol.TaskStateApproved:
			if isReadOnlyStage {
				// Read-only audit/plan task finished and hasn't been consumed yet (marked MERGED once consumed).
				completedReadOnlyTasks = append(completedReadOnlyTasks, t)
			} else {
				approvedImplTasks = append(approvedImplTasks, t)
			}
		case protocol.TaskStateNeedsInput, protocol.TaskStateFailed:
			failedOrBlockedTasks = append(failedOrBlockedTasks, t)
		}
	}

	o.ActiveTaskIDs = activeIDs

	// Process any completed read-only audit or plan tasks first.
	for _, rt := range completedReadOnlyTasks {
		stage := rt.ActiveStage()
		if stage != nil && stage.Kind == protocol.StageAudit {
			s.consumeAuditTask(ctx, o, &rt)
			return
		}
		if stage != nil && stage.Kind == protocol.StagePlan {
			s.consumePlanTask(ctx, o, &rt)
			return
		}
	}

	// If child tasks are still running/queued/CI/review, update wait reason if blocked on capacity/reviewer and wait.
	if len(activeIDs) > 0 {
		topo := s.resolveTopology(ctx, o.RequiredTags, o.ReviewPolicy)
		if topo.EligibleWorkers == 0 {
			o.WaitReason = "waiting for eligible worker capacity"
			_ = s.store.SaveObjective(ctx, o)
		} else {
			// Check if any active task is waiting for a reviewer.
			for _, t := range tasks {
				if t.State == protocol.TaskStateReview && t.ReviewMethod == string(protocol.ReviewMethodWaitingForReviewer) {
					o.WaitReason = "waiting_for_reviewer (" + string(o.ReviewPolicy) + ")"
					_ = s.store.SaveObjective(ctx, o)
					return
				}
			}
			if o.WaitReason != "" {
				o.WaitReason = ""
				_ = s.store.SaveObjective(ctx, o)
			}
		}
		return
	}

	// Handle failed/needs_input child tasks.
	if len(failedOrBlockedTasks) > 0 {
		ft := failedOrBlockedTasks[0]
		if ft.State == protocol.TaskStateNeedsInput {
			o.State = protocol.ObjectiveStateBlocked
			o.Blocker = fmt.Sprintf("child task %s needs input: %s", ft.ID, nonEmpty(ft.LastError, ft.Summary))
			o.NextAction = "operator_intervention"
			_ = s.store.SaveObjective(ctx, o)
			_ = s.store.AppendObjectiveEvent(ctx, o.ID, o.Revision, "OBJECTIVE_BLOCKED", "hub", o.Blocker)
			return
		}
		// Mark failed task as accounted for by transitioning or recording no-progress; if audit/plan failed, increment no-progress.
		stage := ft.ActiveStage()
		if stage != nil && (stage.Kind == protocol.StageAudit || stage.Kind == protocol.StagePlan) {
			o.Budget.NoProgressCycles++
			o.WaitReason = fmt.Sprintf("previous %s task %s failed: %s", stage.Kind, ft.ID, ft.LastError)
			_, _ = s.store.TransitionTask(ctx, ft.ID, protocol.TaskStateCancelled, "objective-hub", "handled failure")
			_ = s.store.SaveObjective(ctx, o)
			if reason := checkObjectiveBudget(o); reason != "" {
				o.State = protocol.ObjectiveStateBlocked
				o.Blocker = reason
				_ = s.store.SaveObjective(ctx, o)
				_ = s.store.AppendObjectiveEvent(ctx, o.ID, o.Revision, "OBJECTIVE_BLOCKED", "hub", reason)
			}
			return
		}
	}

	// Handle approved implementation PRs (one at a time, serialised per repo+base).
	if len(approvedImplTasks) > 0 {
		s.handleApprovedChildTask(ctx, o, &approvedImplTasks[0], mergeLocked)
		return
	}

	// No active or pending child tasks: advance the objective profile!
	switch o.Profile {
	case protocol.ObjectiveProfileStabilise:
		s.advanceStabiliseProfile(ctx, o)
	default:
		s.advanceGeneralProfile(ctx, o)
	}
}

func checkObjectiveBudget(o *protocol.Objective) string {
	b := o.Budget
	if b.MaxSpendUSD > 0 && b.SpentUSD >= b.MaxSpendUSD {
		return fmt.Sprintf("spend budget exhausted ($%.2f / $%.2f)", b.SpentUSD, b.MaxSpendUSD)
	}
	if b.MaxTokens > 0 && (b.InputTokens+b.OutputTokens) >= b.MaxTokens {
		return fmt.Sprintf("token budget exhausted (%d / %d)", b.InputTokens+b.OutputTokens, b.MaxTokens)
	}
	if b.MaxTasks > 0 && b.TasksCreated >= b.MaxTasks {
		return fmt.Sprintf("task budget exhausted (%d / %d)", b.TasksCreated, b.MaxTasks)
	}
	if b.MaxAuditCycles > 0 && b.AuditCycles >= b.MaxAuditCycles {
		return fmt.Sprintf("audit cycle budget exhausted (%d / %d)", b.AuditCycles, b.MaxAuditCycles)
	}
	if b.MaxNoProgressCycles > 0 && b.NoProgressCycles >= b.MaxNoProgressCycles {
		return fmt.Sprintf("no-progress limit reached (%d / %d cycles without progress)", b.NoProgressCycles, b.MaxNoProgressCycles)
	}
	return ""
}

func (s *Server) resolveBaseSHA(ctx context.Context, repo, baseBranch string) string {
	if rr, ok := s.gh.(github.RefResolver); ok && s.gh != nil && repo != "" {
		if sha, err := rr.GetRefSHA(ctx, repo, baseBranch); err == nil && sha != "" {
			return sha
		}
	}
	return ""
}

func (s *Server) handleApprovedChildTask(ctx context.Context, o *protocol.Objective, t *protocol.Task, mergeLocked map[string]string) {
	if o.MergePolicy != protocol.MergePolicyAutoMerge {
		o.State = protocol.ObjectiveStateWaiting
		o.WaitReason = fmt.Sprintf("PR #%d (task %s) approved and waiting for manual merge (merge_policy=pr_only)", t.PRNumber, t.ID)
		o.NextAction = "await_manual_merge"
		_ = s.store.SaveObjective(ctx, o)
		return
	}

	// Prevent concurrent objectives from independently merging conflicting changes on the same repo+base.
	lockKey := o.Repo + "@" + o.BaseBranch
	if holder, locked := mergeLocked[lockKey]; locked && holder != o.ID {
		o.State = protocol.ObjectiveStateWaiting
		o.WaitReason = fmt.Sprintf("waiting for objective %s to finish release verification on %s", holder, lockKey)
		_ = s.store.SaveObjective(ctx, o)
		return
	}

	// Recheck cancellation and revision before external merge action.
	latest, err := s.store.GetObjective(ctx, o.ID)
	if err != nil || latest.State.IsTerminal() || latest.State == protocol.ObjectiveStatePaused || latest.Revision != o.Revision {
		return
	}

	// Idempotent lost-merge-response recovery: check if PR is already merged on GitHub BEFORE
	// checking base movement (since our own merge is what advances the remote base branch!).
	if s.gh != nil && t.Repo != "" && t.PRNumber > 0 {
		if pr, err := s.gh.GetPR(ctx, t.Repo, t.PRNumber); err == nil && pr != nil && strings.EqualFold(pr.State, "merged") {
			mergeSHA := nonEmpty(t.MergeCommitSHA, s.resolveBaseSHA(ctx, o.Repo, o.BaseBranch))
			if mergeSHA == "" {
				mergeSHA = t.LastCommitSHA
			}
			_ = s.store.UpdateTaskMergeAndDeployment(ctx, t.ID, mergeSHA, "pending")
			_, _ = s.store.TransitionTask(ctx, t.ID, protocol.TaskStateMerged, "objective-hub", "reconciled already-merged PR")
			o.LastMergeSHA = mergeSHA
			o.State = protocol.ObjectiveStateVerifying
			o.Phase = "verify_release"
			o.WaitReason = "reconciled merged PR; verifying post-merge release"
			o.CleanAuditCount = 0
			o.CleanAuditSHA = ""
			mergeLocked[lockKey] = o.ID
			_ = s.store.SaveObjective(ctx, o)
			_ = s.store.AppendObjectiveEvent(ctx, o.ID, o.Revision, "MERGE_RECONCILED", "hub", fmt.Sprintf("PR #%d already merged at %s", t.PRNumber, mergeSHA))
			return
		}
	}

	// If base branch moved since we pinned it, reconcile and revalidate integration candidate before merging.
	if remoteBase := s.resolveBaseSHA(ctx, o.Repo, o.BaseBranch); remoteBase != "" && o.PinnedBaseSHA != "" && remoteBase != o.PinnedBaseSHA {
		o.PinnedBaseSHA = remoteBase
		o.CleanAuditCount = 0
		o.CleanAuditSHA = ""
		need := true
		emptyRev := ""
		pendingStatus := "PENDING"
		implStage := 0
		_, _ = s.store.UpdateTaskFields(ctx, t.ID, store.TaskUpdate{
			NeedsRebase:       &need,
			ReviewedCommitSHA: &emptyRev,
			ReviewStatus:      &pendingStatus,
			CurrentStage:      &implStage,
		})
		_, _ = s.store.EnqueueSteer(ctx, t.ID, "", "hub",
			fmt.Sprintf("Base branch %s advanced to %s. Rebase onto origin/%s, re-run verification, and push a fresh commit.", o.BaseBranch, remoteBase, o.BaseBranch))
		_, _ = s.store.TransitionTask(ctx, t.ID, protocol.TaskStateQueued, "objective-hub", "base branch moved; revalidating candidate")
		_ = s.store.SaveObjective(ctx, o)
		_ = s.store.AppendObjectiveEvent(ctx, o.ID, o.Revision, "BASE_MOVED_REVALIDATE", "hub", fmt.Sprintf("base moved to %s; requeued task %s", remoteBase, t.ID))
		return
	}

	// Check mandatory CI jobs by name before merging.
	if s.gh != nil && t.Repo != "" && t.LastCommitSHA != "" && len(o.MandatoryChecks) > 0 {
		ci, err := s.gh.GetCIStatus(ctx, t.Repo, t.LastCommitSHA)
		if err != nil {
			o.WaitReason = "waiting to verify mandatory CI checks: " + err.Error()
			_ = s.store.SaveObjective(ctx, o)
			return
		}
		state, summary := evaluateMandatoryChecks(ci, t.LastCommitSHA, o.MandatoryChecks)
		if state != "success" {
			o.WaitReason = summary
			_ = s.store.SaveObjective(ctx, o)
			return
		}
	}

	// Perform exact-once verified merge.
	merged, err := s.performMerge(ctx, t, o.MergeMethod, false)
	if err != nil {
		// If merge failed due to lost response where PR actually merged, next tick's GetPR check reconciles it!
		o.WaitReason = "merge pending/retry: " + err.Error()
		_ = s.store.SaveObjective(ctx, o)
		_ = s.store.AppendObjectiveEvent(ctx, o.ID, o.Revision, "MERGE_ERROR", "hub", err.Error())
		return
	}

	mergeSHA := nonEmpty(merged.MergeCommitSHA, s.resolveBaseSHA(ctx, o.Repo, o.BaseBranch))
	if mergeSHA == "" {
		mergeSHA = merged.LastCommitSHA
	}
	o.LastMergeSHA = mergeSHA
	o.LastDeploymentStatus = "pending"
	o.CleanAuditCount = 0
	o.CleanAuditSHA = ""
	o.State = protocol.ObjectiveStateVerifying
	o.Phase = "verify_release"
	o.WaitReason = "verifying post-merge checks and deployment"
	o.NextAction = "verify_deployment"
	mergeLocked[lockKey] = o.ID
	_ = s.store.SaveObjective(ctx, o)
	_ = s.store.AppendObjectiveEvent(ctx, o.ID, o.Revision, "PR_MERGED", "hub", fmt.Sprintf("merged task %s PR #%d sha=%s", t.ID, t.PRNumber, mergeSHA))
}

func (s *Server) reconcileObjectiveDeployment(ctx context.Context, o *protocol.Objective) {
	mergeSHA := o.LastMergeSHA
	if mergeSHA == "" {
		mergeSHA = s.resolveBaseSHA(ctx, o.Repo, o.BaseBranch)
	}
	// Verify post-merge mandatory checks on mergeSHA if GitHub client is configured and check runs exist.
	if s.gh != nil && o.Repo != "" && mergeSHA != "" && len(o.MandatoryChecks) > 0 {
		if ci, err := s.gh.GetCIStatus(ctx, o.Repo, mergeSHA); err == nil && ci != nil && len(ci.CheckRuns) > 0 {
			st, sum := evaluateMandatoryChecks(ci, mergeSHA, o.MandatoryChecks)
			if st == "pending" {
				o.WaitReason = "post-merge " + sum
				_ = s.store.SaveObjective(ctx, o)
				return
			}
			if st == "failure" {
				s.triggerDeploymentRecovery(ctx, o, mergeSHA, "post-merge "+sum)
				return
			}
		}
	}

	ev, err := s.verifyObjectiveDeployment(ctx, o, mergeSHA)
	if err != nil {
		o.WaitReason = "deployment check error: " + err.Error()
		_ = s.store.SaveObjective(ctx, o)
		return
	}
	if ev.Unsupported {
		o.State = protocol.ObjectiveStateBlocked
		o.Blocker = "unsupported deployment verification: " + ev.Summary
		o.NextAction = "blocked"
		_ = s.store.SaveObjective(ctx, o)
		_ = s.store.AppendObjectiveEvent(ctx, o.ID, o.Revision, "OBJECTIVE_BLOCKED", "hub", o.Blocker)
		return
	}
	if ev.Pending {
		o.LastDeploymentStatus = "pending"
		o.WaitReason = "waiting for deployment: " + ev.Summary
		_ = s.store.SaveObjective(ctx, o)
		return
	}
	if ev.Failed {
		s.triggerDeploymentRecovery(ctx, o, mergeSHA, ev.Summary)
		return
	}

	// Deployment verified!
	newBase := s.resolveBaseSHA(ctx, o.Repo, o.BaseBranch)
	if newBase == "" {
		newBase = mergeSHA
	}
	o.PinnedBaseSHA = newBase
	o.LastDeploymentStatus = "success"
	o.RecoverySuspended = false
	o.WaitReason = ""
	o.CleanAuditCount = 0
	o.CleanAuditSHA = ""
	o.State = protocol.ObjectiveStateWaiting
	o.Phase = "post_release_audit"
	o.NextAction = "start_fresh_audit"
	_ = s.store.SaveObjective(ctx, o)
	_ = s.store.AppendObjectiveEvent(ctx, o.ID, o.Revision, "DEPLOYMENT_VERIFIED", "hub",
		fmt.Sprintf("sha=%s env=%s worker=%s summary=%s", mergeSHA, ev.Environment, ev.WorkerName, ev.Summary))
}

func (s *Server) triggerDeploymentRecovery(ctx context.Context, o *protocol.Objective, mergeSHA, reason string) {
	o.LastDeploymentStatus = "failure"
	o.RecoverySuspended = true
	o.State = protocol.ObjectiveStateImplementing
	o.Phase = "recovery"
	o.WaitReason = ""
	o.NextAction = "recover_release"

	prompt := fmt.Sprintf("URGENT RELEASE RECOVERY for objective %s.\nPost-merge verification / deployment failed for commit %s:\n%s\n\n"+
		"Diagnose the root cause, implement a minimal reversible fix (or rollback), add a regression test, and push your fix.", o.ID, mergeSHA, reason)
	task, err := s.dispatchObjectiveChildTask(ctx, o, "Recover failed release "+shortSHA(mergeSHA), prompt, nil, "", []string{"Post-merge checks and deployment must succeed"})
	if err != nil {
		o.State = protocol.ObjectiveStateBlocked
		o.Blocker = "failed to dispatch recovery task: " + err.Error()
		_ = s.store.SaveObjective(ctx, o)
		return
	}
	o.ActiveTaskIDs = []string{task.ID}
	o.ChildTaskIDs = append(o.ChildTaskIDs, task.ID)
	o.Budget.TasksCreated++
	_ = s.store.SaveObjective(ctx, o)
	_ = s.store.AppendObjectiveEvent(ctx, o.ID, o.Revision, "RECOVERY_DISPATCHED", "hub", fmt.Sprintf("task=%s sha=%s reason=%s", task.ID, mergeSHA, reason))
}

// --- Stabilise Profile ---

func (s *Server) advanceStabiliseProfile(ctx context.Context, o *protocol.Objective) {
	// Pin current remote base SHA if not pinned yet (or refresh).
	if o.PinnedBaseSHA == "" {
		if sha := s.resolveBaseSHA(ctx, o.Repo, o.BaseBranch); sha != "" {
			o.PinnedBaseSHA = sha
		} else {
			o.PinnedBaseSHA = "HEAD"
		}
	}

	// Dispatch a fresh read-only full audit against PinnedBaseSHA.
	if o.Budget.MaxAuditCycles > 0 && o.Budget.AuditCycles >= o.Budget.MaxAuditCycles {
		o.State = protocol.ObjectiveStateBlocked
		o.Blocker = fmt.Sprintf("audit cycle budget exhausted (%d / %d)", o.Budget.AuditCycles, o.Budget.MaxAuditCycles)
		_ = s.store.SaveObjective(ctx, o)
		return
	}

	findings, _ := s.store.ListObjectiveFindings(ctx, o.ID)
	var prompt strings.Builder
	fmt.Fprintf(&prompt, "Objective: %s\n", o.Goal)
	if len(o.Scope) > 0 {
		fmt.Fprintf(&prompt, "Scope: %s\n", strings.Join(o.Scope, ", "))
	}
	if len(o.CompletionCriteria) > 0 {
		fmt.Fprintf(&prompt, "Completion criteria:\n- %s\n", strings.Join(o.CompletionCriteria, "\n- "))
	}
	if o.BriefContent != "" {
		fmt.Fprintf(&prompt, "\nPersisted Audit Brief (%s, %s):\n%s\n", nonEmpty(o.BriefSource, "inline"), o.BriefDigest, o.BriefContent)
	}
	if len(o.SteerNotes) > 0 {
		fmt.Fprintf(&prompt, "\nOperator Steering Notes:\n- %s\n", strings.Join(o.SteerNotes, "\n- "))
	}
	if len(findings) > 0 {
		fmt.Fprintf(&prompt, "\nPreviously tracked findings (reconcile using stable IDs):\n")
		for _, f := range findings {
			fmt.Fprintf(&prompt, "- [%s] (%s, %s) %s — %s\n", f.ID, f.Severity, f.Status, f.Title, f.File)
		}
	}

	topo := s.resolveTopology(ctx, o.RequiredTags, o.ReviewPolicy)
	revMethod := string(topo.SelectedReviewPath)
	if revMethod == "" {
		revMethod = string(protocol.ReviewMethodFreshThread)
	}

	auditNum := o.Budget.AuditCycles + 1
	dreq := protocol.DispatchTaskRequest{
		Title:             fmt.Sprintf("Audit #%d (%s)", auditNum, shortSHA(o.PinnedBaseSHA)),
		Prompt:            prompt.String(),
		RequiredTags:      o.RequiredTags,
		BaseBranch:        o.BaseBranch,
		Repo:              o.Repo,
		RepoURL:           o.RepoURL,
		ObjectiveID:       o.ID,
		ObjectiveRevision: o.Revision,
		ReviewPolicy:      string(o.ReviewPolicy),
		PinnedSHA:         o.PinnedBaseSHA,
		ReadOnly:          true,
		Pipeline: []protocol.PipelineStage{
			{Kind: protocol.StageAudit, RequiredTags: o.RequiredTags},
		},
	}
	task, err := s.store.CreateTask(ctx, dreq)
	if err != nil {
		o.State = protocol.ObjectiveStateBlocked
		o.Blocker = "create audit task: " + err.Error()
		_ = s.store.SaveObjective(ctx, o)
		return
	}
	_, _ = s.store.UpdateTaskFields(ctx, task.ID, store.TaskUpdate{ReviewMethod: &revMethod})

	o.State = protocol.ObjectiveStateAuditing
	o.Phase = fmt.Sprintf("audit_%d", auditNum)
	o.Budget.AuditCycles = auditNum
	o.Budget.TasksCreated++
	o.ActiveTaskIDs = []string{task.ID}
	o.ChildTaskIDs = append(o.ChildTaskIDs, task.ID)
	o.NextAction = "await_audit"
	o.WaitReason = ""
	_ = s.store.SaveObjective(ctx, o)
	_ = s.store.AppendObjectiveEvent(ctx, o.ID, o.Revision, "AUDIT_DISPATCHED", "hub",
		fmt.Sprintf("task=%s sha=%s audit_num=%d method=%s", task.ID, o.PinnedBaseSHA, auditNum, revMethod))
	s.broadcastWS(protocol.WSTypeWake, map[string]string{"task_id": task.ID, "reason": "objective_audit"})
}

func (s *Server) consumeAuditTask(ctx context.Context, o *protocol.Objective, rt *protocol.Task) {
	// Mark the read-only audit task as MERGED (terminal/consumed) so it won't be reprocessed.
	_, _ = s.store.TransitionTask(ctx, rt.ID, protocol.TaskStateMerged, "objective-hub", "audit report consumed")

	var report protocol.StructuredAuditReport
	raw := strings.TrimSpace(rt.StructuredOutput)
	if raw == "" {
		raw = strings.TrimSpace(rt.Summary)
	}
	parseErr := json.Unmarshal([]byte(raw), &report)
	sha := nonEmpty(report.SHA, nonEmpty(rt.PinnedSHA, o.PinnedBaseSHA))

	// Partial or malformed audit is NEVER success!
	if parseErr != nil || !report.Complete {
		o.Budget.NoProgressCycles++
		o.CleanAuditCount = 0
		o.CleanAuditSHA = ""
		_, _ = s.store.RecordObjectiveAudit(ctx, protocol.ObjectiveAudit{
			ObjectiveID:  o.ID,
			TaskID:       rt.ID,
			SHA:          sha,
			Complete:     false,
			Clean:        false,
			Coverage:     report.Coverage,
			Summary:      nonEmpty(report.Summary, "incomplete or unparseable audit report"),
			WorkerID:     rt.ReviewedByWorkerID,
			Provider:     rt.ReviewProvider,
			Model:        rt.ReviewModel,
			ReviewMethod: protocol.ReviewMethod(rt.ReviewMethod),
			ThreadID:     rt.ReviewThreadID,
			ChildID:      rt.ReviewChildID,
			Attempt:      rt.Attempt,
		})
		if reason := checkObjectiveBudget(o); reason != "" {
			o.State = protocol.ObjectiveStateBlocked
			o.Blocker = "partial audit and " + reason
		} else {
			o.State = protocol.ObjectiveStateWaiting
			o.WaitReason = "audit incomplete; retrying full audit"
		}
		_ = s.store.SaveObjective(ctx, o)
		_ = s.store.AppendObjectiveEvent(ctx, o.ID, o.Revision, "AUDIT_INCOMPLETE", "hub", nonEmpty(report.Summary, "partial audit rejected"))
		return
	}

	// Reconcile findings using stable IDs and evidence.
	existingList, _ := s.store.ListObjectiveFindings(ctx, o.ID)
	existingByID := make(map[string]protocol.ObjectiveFinding, len(existingList))
	for _, f := range existingList {
		existingByID[f.ID] = f
	}

	for _, rid := range report.ResolvedFindingIDs {
		if ex, ok := existingByID[rid]; ok {
			ex.Status = protocol.FindingStatusResolved
			ex.LastSeenSHA = sha
			_ = s.store.UpsertObjectiveFinding(ctx, ex)
			existingByID[rid] = ex
		}
	}
	for _, rej := range report.RejectedFindingIDs {
		if ex, ok := existingByID[rej]; ok {
			ex.Status = protocol.FindingStatusRejected
			ex.LastSeenSHA = sha
			_ = s.store.UpsertObjectiveFinding(ctx, ex)
			existingByID[rej] = ex
		}
	}

	proposalsByID := make(map[string]protocol.AuditFindingProposal, len(report.Findings))
	for i, prop := range report.Findings {
		fid := strings.TrimSpace(prop.ID)
		if fid == "" {
			fid = fmt.Sprintf("finding-%d", i+1)
		}
		proposalsByID[fid] = prop
		sev := strings.ToLower(strings.TrimSpace(prop.Severity))
		if sev == "" {
			sev = "medium"
		}
		status := protocol.FindingStatusConfirmed
		if strings.EqualFold(prop.Confidence, "uncertain") {
			status = protocol.FindingStatusUncertain
		}
		var attempts int
		firstSHA := sha
		if ex, exists := existingByID[fid]; exists {
			attempts = ex.Attempts
			if ex.FirstSeenSHA != "" {
				firstSHA = ex.FirstSeenSHA
			}
			if ex.Status == protocol.FindingStatusResolved {
				status = protocol.FindingStatusRegressed
			}
		} else if status == protocol.FindingStatusConfirmed {
			status = protocol.FindingStatusNewlyDiscovered
		}
		f := protocol.ObjectiveFinding{
			ID:                   fid,
			ObjectiveID:          o.ID,
			Title:                prop.Title,
			Description:          prop.Description,
			Severity:             sev,
			Status:               status,
			File:                 prop.File,
			TargetFiles:          prop.TargetFiles,
			Evidence:             prop.Evidence,
			FirstSeenSHA:         firstSHA,
			LastSeenSHA:          sha,
			Attempts:             attempts,
			IntroducedRegression: prop.IntroducedRegression || status == protocol.FindingStatusRegressed,
		}
		_ = s.store.UpsertObjectiveFinding(ctx, f)
		existingByID[fid] = f
	}

	// Evaluate open material defects (critical/high or introduced regression).
	var actionable []protocol.ObjectiveFinding
	openCritHigh := 0
	openRegressions := 0
	for _, f := range existingByID {
		if f.Status == protocol.FindingStatusResolved || f.Status == protocol.FindingStatusRejected {
			continue
		}
		if f.IntroducedRegression {
			openRegressions++
		}
		isCritHigh := f.Severity == "critical" || f.Severity == "high"
		if isCritHigh && f.Status != protocol.FindingStatusUncertain {
			openCritHigh++
		}
		if isCritHigh || f.IntroducedRegression {
			actionable = append(actionable, f)
		}
	}
	sort.Slice(actionable, func(i, j int) bool {
		return severityRank(actionable[i].Severity) > severityRank(actionable[j].Severity)
	})

	isClean := report.NoMaterialIssues && openCritHigh == 0 && openRegressions == 0 && len(report.Findings) == 0

	// Check whether prior clean audit used the same worker (record accurately!).
	priorAudits, _ := s.store.ListObjectiveAudits(ctx, o.ID)
	crossProv := false
	if len(priorAudits) > 0 {
		last := priorAudits[len(priorAudits)-1]
		if last.Provider != "" && rt.ReviewProvider != "" && !strings.EqualFold(last.Provider, rt.ReviewProvider) {
			crossProv = true
		}
	}

	_, _ = s.store.RecordObjectiveAudit(ctx, protocol.ObjectiveAudit{
		ObjectiveID:   o.ID,
		TaskID:        rt.ID,
		SHA:           sha,
		Complete:      true,
		Clean:         isClean,
		Coverage:      report.Coverage,
		Summary:       report.Summary,
		WorkerID:      nonEmpty(rt.ReviewedByWorkerID, rt.AssignedWorkerID),
		Provider:      rt.ReviewProvider,
		Model:         rt.ReviewModel,
		ReviewMethod:  protocol.ReviewMethod(rt.ReviewMethod),
		ThreadID:      rt.ReviewThreadID,
		ChildID:       rt.ReviewChildID,
		Attempt:       rt.Attempt,
		CrossProvider: crossProv,
		FindingCount:  len(report.Findings),
	})

	o.LastAuditSHA = sha
	if isClean {
		if o.CleanAuditSHA == sha {
			o.CleanAuditCount++
		} else {
			o.CleanAuditSHA = sha
			o.CleanAuditCount = 1
		}
		o.Budget.NoProgressCycles = 0
		_ = s.store.AppendObjectiveEvent(ctx, o.ID, o.Revision, "CLEAN_AUDIT_RECORDED", "hub",
			fmt.Sprintf("sha=%s clean_count=%d/2 worker=%s method=%s", sha, o.CleanAuditCount, rt.ReviewedByWorkerID, rt.ReviewMethod))

		if o.CleanAuditCount >= 2 {
			o.State = protocol.ObjectiveStateCompleted
			o.Phase = "completed"
			o.WaitReason = ""
			o.NextAction = "none"
			_ = s.store.SaveObjective(ctx, o)
			_ = s.store.AppendObjectiveEvent(ctx, o.ID, o.Revision, "OBJECTIVE_COMPLETED", "hub",
				fmt.Sprintf("completed after %d clean full audits on unchanged SHA %s", o.CleanAuditCount, sha))
			s.notifySSE("objective_completed")
			return
		}
		// Need 2nd separate clean full audit on the same unchanged SHA (no commit or deployment!).
		o.State = protocol.ObjectiveStateWaiting
		o.Phase = "second_clean_audit"
		o.NextAction = "dispatch_second_clean_audit"
		_ = s.store.SaveObjective(ctx, o)
		return
	}

	// Material findings exist: reset clean audit count.
	o.CleanAuditCount = 0
	o.CleanAuditSHA = ""

	if len(actionable) == 0 {
		// Only medium/low or uncertain findings remained, yet report did not mark no_material_issues.
		o.Budget.NoProgressCycles++
		o.State = protocol.ObjectiveStateWaiting
		o.NextAction = "re_audit"
		_ = s.store.SaveObjective(ctx, o)
		return
	}

	// Select bounded, reversible fixes respecting concurrency and target_files ownership.
	topo := s.resolveTopology(ctx, o.RequiredTags, o.ReviewPolicy)
	maxPar := o.Budget.MaxConcurrentTasks
	if maxPar <= 0 {
		maxPar = 1
	}
	if topo.EligibleWorkers <= 1 {
		maxPar = 1 // Sequential with one writer when only one worker exists.
	} else if topo.EligibleWorkers < maxPar {
		maxPar = topo.EligibleWorkers
	}

	var dispatched []string
	usedFiles := map[string]bool{}
	exhaustedAll := true
	for _, f := range actionable {
		if o.Budget.MaxRetriesPerFinding > 0 && f.Attempts >= o.Budget.MaxRetriesPerFinding {
			continue
		}
		exhaustedAll = false
		if len(dispatched) >= maxPar {
			break
		}
		tfiles := f.TargetFiles
		if len(tfiles) == 0 && f.File != "" {
			tfiles = []string{f.File}
		}
		// Prevent overlapping target files in parallel dispatches.
		overlap := false
		for _, tf := range tfiles {
			if usedFiles[tf] {
				overlap = true
				break
			}
		}
		if overlap && len(dispatched) > 0 {
			continue
		}
		prop := proposalsByID[f.ID]
		fixPrompt := prop.FixPrompt
		if fixPrompt == "" {
			fixPrompt = fmt.Sprintf("Fix finding [%s] (%s): %s\n\nDetails: %s\nEvidence: %s\nFile: %s\n\n"+
				"Implement a bounded, reversible fix without removing features. Add a regression test when feasible.",
				f.ID, f.Severity, f.Title, f.Description, f.Evidence, f.File)
		}
		task, err := s.dispatchObjectiveChildTask(ctx, o, fmt.Sprintf("Fix [%s]: %s", f.ID, f.Title), fixPrompt, tfiles, prop.VerifyCommand, []string{
			fmt.Sprintf("Finding %s (%s) is resolved without regressions", f.ID, f.Title),
			"Regression test added where feasible",
		})
		if err != nil {
			continue
		}
		f.Attempts++
		f.TaskID = task.ID
		_ = s.store.UpsertObjectiveFinding(ctx, f)
		for _, tf := range tfiles {
			usedFiles[tf] = true
		}
		dispatched = append(dispatched, task.ID)
		o.ChildTaskIDs = append(o.ChildTaskIDs, task.ID)
		o.Budget.TasksCreated++
	}

	if len(dispatched) == 0 {
		if exhaustedAll {
			o.State = protocol.ObjectiveStateBlocked
			o.Blocker = fmt.Sprintf("repeated finding retry limit (%d) exhausted without resolution", o.Budget.MaxRetriesPerFinding)
			o.NextAction = "blocked"
			_ = s.store.SaveObjective(ctx, o)
			_ = s.store.AppendObjectiveEvent(ctx, o.ID, o.Revision, "OBJECTIVE_BLOCKED", "hub", o.Blocker)
			return
		}
		o.Budget.NoProgressCycles++
		o.State = protocol.ObjectiveStateWaiting
		_ = s.store.SaveObjective(ctx, o)
		return
	}

	o.State = protocol.ObjectiveStateImplementing
	o.Phase = "implementing_fixes"
	o.ActiveTaskIDs = dispatched
	o.NextAction = "await_fixes"
	_ = s.store.SaveObjective(ctx, o)
	_ = s.store.AppendObjectiveEvent(ctx, o.ID, o.Revision, "FIXES_DISPATCHED", "hub", fmt.Sprintf("tasks=%v", dispatched))
}

// --- General Profile ---

func (s *Server) advanceGeneralProfile(ctx context.Context, o *protocol.Objective) {
	if o.PinnedBaseSHA == "" && o.Repo != "" {
		o.PinnedBaseSHA = s.resolveBaseSHA(ctx, o.Repo, o.BaseBranch)
	}
	tasks, _ := s.store.ListObjectiveTasks(ctx, o.ID)
	var prompt strings.Builder
	fmt.Fprintf(&prompt, "Objective: %s\n", o.Goal)
	if len(o.Scope) > 0 {
		fmt.Fprintf(&prompt, "Scope: %s\n", strings.Join(o.Scope, ", "))
	}
	if len(o.CompletionCriteria) > 0 {
		fmt.Fprintf(&prompt, "Completion criteria:\n- %s\n", strings.Join(o.CompletionCriteria, "\n- "))
	}
	if o.BriefContent != "" {
		fmt.Fprintf(&prompt, "\nPersisted Brief (%s):\n%s\n", o.BriefDigest, o.BriefContent)
	}
	if len(o.SteerNotes) > 0 {
		fmt.Fprintf(&prompt, "\nOperator Steering Notes:\n- %s\n", strings.Join(o.SteerNotes, "\n- "))
	}
	if len(tasks) > 0 {
		fmt.Fprintf(&prompt, "\nCompleted child tasks so far:\n")
		for _, t := range tasks {
			fmt.Fprintf(&prompt, "- %s (%s): %s\n", t.ID, t.State, t.Title)
		}
	}

	dreq := protocol.DispatchTaskRequest{
		Title:             "Plan/Evaluate: " + truncateStr(o.Goal, 48),
		Prompt:            prompt.String(),
		RequiredTags:      o.RequiredTags,
		BaseBranch:        o.BaseBranch,
		Repo:              o.Repo,
		RepoURL:           o.RepoURL,
		ObjectiveID:       o.ID,
		ObjectiveRevision: o.Revision,
		ReviewPolicy:      string(o.ReviewPolicy),
		PinnedSHA:         o.PinnedBaseSHA,
		ReadOnly:          true,
		Pipeline: []protocol.PipelineStage{
			{Kind: protocol.StagePlan, RequiredTags: o.RequiredTags},
		},
	}
	task, err := s.store.CreateTask(ctx, dreq)
	if err != nil {
		o.State = protocol.ObjectiveStateBlocked
		o.Blocker = "create plan task: " + err.Error()
		_ = s.store.SaveObjective(ctx, o)
		return
	}
	o.State = protocol.ObjectiveStatePlanning
	o.Phase = "planning"
	o.ActiveTaskIDs = []string{task.ID}
	o.ChildTaskIDs = append(o.ChildTaskIDs, task.ID)
	o.Budget.TasksCreated++
	o.NextAction = "await_plan"
	_ = s.store.SaveObjective(ctx, o)
	_ = s.store.AppendObjectiveEvent(ctx, o.ID, o.Revision, "PLAN_DISPATCHED", "hub", "task="+task.ID)
	s.broadcastWS(protocol.WSTypeWake, map[string]string{"task_id": task.ID, "reason": "objective_plan"})
}

func (s *Server) consumePlanTask(ctx context.Context, o *protocol.Objective, pt *protocol.Task) {
	_, _ = s.store.TransitionTask(ctx, pt.ID, protocol.TaskStateMerged, "objective-hub", "plan consumed")

	var plan protocol.StructuredPlanResult
	raw := strings.TrimSpace(pt.StructuredOutput)
	if raw == "" {
		raw = strings.TrimSpace(pt.Summary)
	}
	if err := json.Unmarshal([]byte(raw), &plan); err != nil {
		o.Budget.NoProgressCycles++
		o.State = protocol.ObjectiveStateWaiting
		o.WaitReason = "plan output was not valid JSON; retrying"
		_ = s.store.SaveObjective(ctx, o)
		return
	}
	if plan.Blocker != "" {
		o.State = protocol.ObjectiveStateBlocked
		o.Blocker = plan.Blocker
		_ = s.store.SaveObjective(ctx, o)
		_ = s.store.AppendObjectiveEvent(ctx, o.ID, o.Revision, "OBJECTIVE_BLOCKED", "hub", plan.Blocker)
		return
	}
	if plan.Complete {
		o.State = protocol.ObjectiveStateCompleted
		o.Phase = "completed"
		o.WaitReason = ""
		o.NextAction = "none"
		_ = s.store.SaveObjective(ctx, o)
		_ = s.store.AppendObjectiveEvent(ctx, o.ID, o.Revision, "OBJECTIVE_COMPLETED", "hub", plan.Summary)
		s.notifySSE("objective_completed")
		return
	}
	if len(plan.Steps) == 0 {
		o.Budget.NoProgressCycles++
		o.State = protocol.ObjectiveStateWaiting
		o.WaitReason = "planner proposed no steps and did not mark complete"
		_ = s.store.SaveObjective(ctx, o)
		return
	}

	var dispatched []string
	for _, st := range plan.Steps {
		t, err := s.dispatchObjectiveChildTask(ctx, o, st.Title, st.Prompt, st.TargetFiles, st.VerifyCommand, st.AcceptanceCriteria)
		if err != nil {
			continue
		}
		dispatched = append(dispatched, t.ID)
		o.ChildTaskIDs = append(o.ChildTaskIDs, t.ID)
		o.Budget.TasksCreated++
	}
	o.State = protocol.ObjectiveStateImplementing
	o.Phase = "implementing"
	o.ActiveTaskIDs = dispatched
	o.NextAction = "await_steps"
	_ = s.store.SaveObjective(ctx, o)
	_ = s.store.AppendObjectiveEvent(ctx, o.ID, o.Revision, "STEPS_DISPATCHED", "hub", fmt.Sprintf("tasks=%v", dispatched))
}

func (s *Server) dispatchObjectiveChildTask(ctx context.Context, o *protocol.Objective, title, prompt string, targetFiles []string, verifyCmd string, criteria []string) (*protocol.Task, error) {
	pipeline := []protocol.PipelineStage{
		{Kind: protocol.StageImplement, RequiredTags: o.RequiredTags},
		{Kind: protocol.StageReview, RequiredTags: o.RequiredTags},
	}
	dreq := protocol.DispatchTaskRequest{
		Title:              title,
		Prompt:             prompt,
		RequiredTags:       o.RequiredTags,
		BaseBranch:         o.BaseBranch,
		Repo:               o.Repo,
		RepoURL:            o.RepoURL,
		TargetFiles:        targetFiles,
		VerifyCommand:      verifyCmd,
		Pipeline:           pipeline,
		ObjectiveID:        o.ID,
		ObjectiveRevision:  o.Revision,
		ReviewPolicy:       string(o.ReviewPolicy),
		AcceptanceCriteria: criteria,
	}
	task, err := s.store.CreateTask(ctx, dreq)
	if err != nil {
		return nil, err
	}
	s.broadcastWS(protocol.WSTypeWake, map[string]string{"task_id": task.ID, "reason": "objective_child_task"})
	return task, nil
}

func severityRank(s string) int {
	switch strings.ToLower(s) {
	case "critical":
		return 4
	case "high":
		return 3
	case "medium":
		return 2
	case "low":
		return 1
	default:
		return 0
	}
}

func shortSHA(sha string) string {
	if len(sha) > 8 {
		return sha[:8]
	}
	return sha
}

func truncateStr(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "..."
}
