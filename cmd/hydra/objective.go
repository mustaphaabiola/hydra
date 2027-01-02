package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/mustaphaabiola/hydra/internal/envfile"
	"github.com/mustaphaabiola/hydra/internal/protocol"
	"github.com/mustaphaabiola/hydra/internal/state"
)

type multiFlag []string

func (m *multiFlag) String() string { return strings.Join(*m, ",") }
func (m *multiFlag) Set(v string) error {
	for _, part := range strings.Split(v, ",") {
		if p := strings.TrimSpace(part); p != "" {
			*m = append(*m, p)
		}
	}
	return nil
}

func resolveHubClientConfig(hubURL, token string) (string, string) {
	if hubURL == "" || token == "" {
		if info, err := state.LoadHubInfo(); err == nil {
			if hubURL == "" {
				if info.LocalURL != "" {
					hubURL = info.LocalURL
				} else {
					hubURL = info.HubURL
				}
			}
			if token == "" {
				token = info.Token
			}
		}
	}
	if hubURL == "" {
		hubURL = "http://127.0.0.1:7337"
	}
	return strings.TrimRight(hubURL, "/"), token
}

func hubHTTPJSON(hubURL, token, method, path string, body any) ([]byte, int, error) {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, 0, err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, hubURL+path, r)
	if err != nil {
		return nil, 0, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	hc := &http.Client{Timeout: 30 * time.Second}
	resp, err := hc.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode >= 300 {
		return b, resp.StatusCode, fmt.Errorf("hub %s %s (%d): %s", method, path, resp.StatusCode, strings.TrimSpace(string(b)))
	}
	return b, resp.StatusCode, nil
}

func runObjective(args []string) {
	if len(args) < 1 {
		objectiveUsage()
		os.Exit(2)
	}
	sub := args[0]
	rest := args[1:]

	switch sub {
	case "start", "create":
		runObjectiveStart(rest)
	case "list", "ls":
		runObjectiveList(rest)
	case "status", "get":
		runObjectiveStatus(rest)
	case "events":
		runObjectiveEvents(rest)
	case "pause":
		runObjectiveAction(rest, "pause")
	case "resume":
		runObjectiveAction(rest, "resume")
	case "steer":
		runObjectiveSteer(rest)
	case "cancel":
		runObjectiveAction(rest, "cancel")
	default:
		objectiveUsage()
		os.Exit(2)
	}
}

func objectiveUsage() {
	fmt.Fprintln(os.Stderr, `Hydra Durable Objectives

Usage:
  hydra objective start  [flags]              Submit a durable objective (or --dry-run)
  hydra objective list   [flags]              List all durable objectives
  hydra objective status <objective-id>       Inspect objective status, findings, audits, and tasks
  hydra objective events <objective-id> [--follow]  Show or stream objective event history
  hydra objective pause  <objective-id>       Pause an active objective
  hydra objective resume <objective-id>       Resume a paused objective
  hydra objective steer  <objective-id> --message "..."  Steer an active objective
  hydra objective cancel <objective-id>       Cancel an objective and its active child tasks`)
}

func runObjectiveStart(args []string) {
	_ = envfile.LoadDefault(envfile.ExtractEnvFlag(args))
	fs := flag.NewFlagSet("objective start", flag.ExitOnError)
	_ = fs.String("env", "", "Optional path to .env file")
	hubURL := fs.String("hub", envOr("HYDRA_HUB_URL", ""), "Hub HTTP URL (auto-read from hub.json)")
	token := fs.String("token", envOr("HYDRA_TOKEN", ""), "Bearer auth token (auto-read from hub.json)")
	repo := fs.String("repo", envOr("HYDRA_REPO", ""), "GitHub repository (owner/repo)")
	repoURL := fs.String("repo-url", "", "Optional explicit git clone URL")
	base := fs.String("base", "main", "Base branch (default: main)")
	goal := fs.String("goal", "", "Plain-language objective goal (required)")
	profile := fs.String("profile", "general", "Execution profile: general or stabilise")
	briefPath := fs.String("brief", "", "Optional path to a local brief markdown file (persisted in SQLite at submission)")
	review := fs.String("review", "adaptive", "Review policy: adaptive, distinct_worker, distinct_provider, human_approval")
	reviewWait := fs.Int("review-wait", 30, "Bounded wait in seconds for busy distinct worker before adaptive fallback")
	autoMerge := fs.Bool("auto-merge", false, "Explicitly authorise the Hub to merge qualifying PRs one at a time (default: pr_only)")
	mergeMethod := fs.String("merge-method", "squash", "Merge method: squash, merge, rebase")
	requestKey := fs.String("request-key", "", "Optional idempotency request key")
	dryRun := fs.Bool("dry-run", false, "Read-only dry run reporting topology, checks, review fallback, and release policy")
	asJSON := fs.Bool("json", false, "Output raw JSON")
	maxSpend := fs.Float64("max-spend", 0, "Maximum USD spend budget")
	maxTokens := fs.Int64("max-tokens", 0, "Maximum total token budget")
	maxTasks := fs.Int("max-tasks", 20, "Maximum child tasks")
	maxAudits := fs.Int("max-audits", 10, "Maximum audit cycles")
	deployProvider := fs.String("deploy-provider", "", "Optional required deployment verifier (e.g. cloudflare, github)")
	deployEnv := fs.String("deploy-env", "", "Required deployment environment (e.g. production)")
	deployWorker := fs.String("deploy-worker", "", "Required Cloudflare Worker name")

	var tags, scope, criteria, mandatoryChecks, smokeURLs multiFlag
	fs.Var(&tags, "tags", "Required worker tags (comma-separated or repeatable)")
	fs.Var(&scope, "scope", "Optional repository scope paths (comma-separated or repeatable)")
	fs.Var(&criteria, "criteria", "Completion criteria (repeatable)")
	fs.Var(&mandatoryChecks, "mandatory-check", "Mandatory GitHub Actions check job name (repeatable or comma-separated)")
	fs.Var(&smokeURLs, "smoke-url", "Read-only HTTP smoke check URL for deployment verification (repeatable)")
	_ = fs.Parse(args)

	if strings.TrimSpace(*goal) == "" {
		log.Fatalf("--goal is required")
	}

	var briefContent, briefSource string
	if *briefPath != "" {
		resolved := envfile.ExpandHome(*briefPath)
		b, err := os.ReadFile(resolved)
		if err != nil {
			log.Fatalf("read brief %s: %v", *briefPath, err)
		}
		briefContent = string(b)
		briefSource = *briefPath
	}

	mergePolicy := protocol.MergePolicyPROnly
	if *autoMerge {
		mergePolicy = protocol.MergePolicyAutoMerge
	}

	deployPolicy := protocol.DeploymentPolicy{
		Required:    *deployProvider != "" || *deployEnv != "" || *deployWorker != "" || len(smokeURLs) > 0,
		Provider:    *deployProvider,
		Environment: *deployEnv,
		WorkerName:  *deployWorker,
		SmokeURLs:   smokeURLs,
	}

	req := protocol.CreateObjectiveRequest{
		RequestKey:         *requestKey,
		Goal:               *goal,
		Profile:            protocol.ObjectiveProfile(*profile),
		Repo:               *repo,
		RepoURL:            *repoURL,
		BaseBranch:         *base,
		Scope:              scope,
		CompletionCriteria: criteria,
		RequiredTags:       tags,
		BriefContent:       briefContent,
		BriefSource:        briefSource,
		ReviewPolicy:       protocol.ReviewPolicy(*review),
		ReviewWaitSeconds:  *reviewWait,
		AutoMerge:          *autoMerge,
		MergePolicy:        mergePolicy,
		MergeMethod:        *mergeMethod,
		MandatoryChecks:    mandatoryChecks,
		DeploymentPolicy:   deployPolicy,
		Budget: protocol.ObjectiveBudget{
			MaxSpendUSD:    *maxSpend,
			MaxTokens:      *maxTokens,
			MaxTasks:       *maxTasks,
			MaxAuditCycles: *maxAudits,
		},
		DryRun: *dryRun,
	}

	u, tok := resolveHubClientConfig(*hubURL, *token)
	raw, _, err := hubHTTPJSON(u, tok, http.MethodPost, "/api/v1/objectives", req)
	if err != nil {
		log.Fatalf("%v", err)
	}
	if *asJSON {
		printPrettyJSON(raw)
		return
	}

	if *dryRun {
		var dr protocol.ObjectiveDryRunResponse
		_ = json.Unmarshal(raw, &dr)
		fmt.Printf("DRY RUN (read-only, nothing persisted)\n")
		fmt.Printf("  Profile:          %s\n", dr.Profile)
		fmt.Printf("  Repo / Base:      %s (%s)\n", dr.Repo, dr.BaseBranch)
		fmt.Printf("  Review Policy:    %s -> %s (fallback: %s)\n", dr.ReviewPolicy, dr.Topology.SelectedReviewPath, dr.Topology.FallbackPath)
		fmt.Printf("  Merge Policy:     %s\n", dr.MergePolicy)
		fmt.Printf("  Workers Eligible: %d / %d registered (providers: %s, slots: %d, native_subagent: %v)\n",
			dr.Topology.EligibleWorkers, dr.Topology.RegisteredWorkers, strings.Join(dr.Topology.Providers, ","), dr.Topology.TotalSlots, dr.Topology.NativeSubagentOK)
		if len(dr.MandatoryChecks) > 0 {
			fmt.Printf("  Mandatory Checks: %s\n", strings.Join(dr.MandatoryChecks, ", "))
		}
		if dr.BriefDigest != "" {
			fmt.Printf("  Brief Digest:     %s\n", dr.BriefDigest)
		}
		for _, w := range dr.Warnings {
			fmt.Printf("  Warning:          %s\n", w)
		}
		return
	}

	var resp struct {
		Objective protocol.Objective               `json:"objective"`
		Created   bool                             `json:"created"`
		Topology  protocol.ObjectiveTopologySummary `json:"topology"`
	}
	_ = json.Unmarshal(raw, &resp)
	o := resp.Objective
	verb := "Accepted"
	if !resp.Created {
		verb = "Existing (idempotent)"
	}
	fmt.Printf("%s objective %s\n", verb, o.ID)
	fmt.Printf("  State / Phase:    %s (%s, rev %d)\n", o.State, o.Phase, o.Revision)
	fmt.Printf("  Profile:          %s\n", o.Profile)
	fmt.Printf("  Repo / Base:      %s (%s)\n", o.Repo, o.BaseBranch)
	fmt.Printf("  Review Policy:    %s -> %s\n", o.ReviewPolicy, resp.Topology.SelectedReviewPath)
	fmt.Printf("  Merge Policy:     %s\n", o.MergePolicy)
	if o.BriefDigest != "" {
		fmt.Printf("  Brief Persisted:  %s (%s)\n", o.BriefSource, o.BriefDigest)
	}
	fmt.Printf("  Inspect:          hydra objective status %s\n", o.ID)
	fmt.Printf("  Follow events:    hydra objective events %s --follow\n", o.ID)
}

func runObjectiveList(args []string) {
	fs := flag.NewFlagSet("objective list", flag.ExitOnError)
	hubURL := fs.String("hub", envOr("HYDRA_HUB_URL", ""), "Hub HTTP URL")
	token := fs.String("token", envOr("HYDRA_TOKEN", ""), "Bearer auth token")
	asJSON := fs.Bool("json", false, "Output raw JSON")
	_ = fs.Parse(args)

	u, tok := resolveHubClientConfig(*hubURL, *token)
	raw, _, err := hubHTTPJSON(u, tok, http.MethodGet, "/api/v1/objectives", nil)
	if err != nil {
		log.Fatalf("%v", err)
	}
	if *asJSON {
		printPrettyJSON(raw)
		return
	}
	var resp struct {
		Objectives []protocol.Objective `json:"objectives"`
	}
	_ = json.Unmarshal(raw, &resp)
	if len(resp.Objectives) == 0 {
		fmt.Println("No objectives found.")
		return
	}
	for _, o := range resp.Objectives {
		fmt.Printf("%s  %-12s  %-9s  rev=%-2d  clean=%d/2  %s  (%s)\n",
			o.ID, o.State, o.Profile, o.Revision, o.CleanAuditCount, o.Repo, o.Goal)
	}
}

func runObjectiveStatus(args []string) {
	fs := flag.NewFlagSet("objective status", flag.ExitOnError)
	hubURL := fs.String("hub", envOr("HYDRA_HUB_URL", ""), "Hub HTTP URL")
	token := fs.String("token", envOr("HYDRA_TOKEN", ""), "Bearer auth token")
	asJSON := fs.Bool("json", false, "Output raw JSON")
	_ = fs.Parse(args)
	if fs.NArg() < 1 {
		log.Fatalf("Usage: hydra objective status <objective-id>")
	}
	id := fs.Arg(0)

	u, tok := resolveHubClientConfig(*hubURL, *token)
	raw, _, err := hubHTTPJSON(u, tok, http.MethodGet, "/api/v1/objectives/"+id, nil)
	if err != nil {
		log.Fatalf("%v", err)
	}
	if *asJSON {
		printPrettyJSON(raw)
		return
	}
	var st protocol.ObjectiveStatusResponse
	_ = json.Unmarshal(raw, &st)
	o := st.Objective
	if o == nil {
		log.Fatalf("objective not found")
	}
	fmt.Printf("Objective: %s\n", o.ID)
	fmt.Printf("  Goal:             %s\n", o.Goal)
	fmt.Printf("  State / Phase:    %s (%s, rev %d)\n", o.State, o.Phase, o.Revision)
	fmt.Printf("  Profile:          %s\n", o.Profile)
	fmt.Printf("  Repo / Base:      %s (%s @ %s)\n", o.Repo, o.BaseBranch, o.PinnedBaseSHA)
	fmt.Printf("  Review / Merge:   %s (%s) / %s\n", o.ReviewPolicy, st.Topology.SelectedReviewPath, o.MergePolicy)
	fmt.Printf("  Clean Audits:     %d/2 (sha=%s)\n", o.CleanAuditCount, o.CleanAuditSHA)
	fmt.Printf("  Budget:           tasks=%d/%d audits=%d/%d spend=$%.2f/$%.2f\n",
		o.Budget.TasksCreated, o.Budget.MaxTasks, o.Budget.AuditCycles, o.Budget.MaxAuditCycles, o.Budget.SpentUSD, o.Budget.MaxSpendUSD)
	if o.WaitReason != "" {
		fmt.Printf("  Waiting:          %s\n", o.WaitReason)
	}
	if o.Blocker != "" {
		fmt.Printf("  Blocker:          %s\n", o.Blocker)
	}
	if len(st.Findings) > 0 {
		fmt.Printf("  Findings (%d):\n", len(st.Findings))
		for _, f := range st.Findings {
			fmt.Printf("    - [%s] %-8s %-16s %s (%s)\n", f.ID, f.Severity, f.Status, f.Title, f.File)
		}
	}
	if len(st.Audits) > 0 {
		fmt.Printf("  Audits (%d):\n", len(st.Audits))
		for _, a := range st.Audits {
			fmt.Printf("    - #%d sha=%s complete=%v clean=%v worker=%s method=%s\n", a.ID, a.SHA, a.Complete, a.Clean, a.WorkerID, a.ReviewMethod)
		}
	}
	if len(st.Tasks) > 0 {
		fmt.Printf("  Child Tasks (%d):\n", len(st.Tasks))
		for _, t := range st.Tasks {
			fmt.Printf("    - %s %-12s stage=%d pr=#%d rev=%s(%s) %s\n", t.ID, t.State, t.CurrentStage, t.PRNumber, t.ReviewStatus, t.ReviewMethod, t.Title)
		}
	}
}

func runObjectiveEvents(args []string) {
	fs := flag.NewFlagSet("objective events", flag.ExitOnError)
	hubURL := fs.String("hub", envOr("HYDRA_HUB_URL", ""), "Hub HTTP URL")
	token := fs.String("token", envOr("HYDRA_TOKEN", ""), "Bearer auth token")
	follow := fs.Bool("follow", false, "Follow new events continuously")
	_ = fs.Parse(args)
	if fs.NArg() < 1 {
		log.Fatalf("Usage: hydra objective events <objective-id> [--follow]")
	}
	id := fs.Arg(0)
	u, tok := resolveHubClientConfig(*hubURL, *token)

	var lastID int64
	for {
		path := fmt.Sprintf("/api/v1/objectives/%s/events?after_id=%d", id, lastID)
		raw, _, err := hubHTTPJSON(u, tok, http.MethodGet, path, nil)
		if err != nil {
			log.Fatalf("%v", err)
		}
		var resp struct {
			Events []protocol.ObjectiveEvent `json:"events"`
		}
		_ = json.Unmarshal(raw, &resp)
		for _, ev := range resp.Events {
			fmt.Printf("%s [rev %d] %-24s (%s) %s\n", ev.CreatedAt.Format(time.RFC3339), ev.Revision, ev.EventType, ev.Actor, ev.Payload)
			if ev.ID > lastID {
				lastID = ev.ID
			}
		}
		if !*follow {
			return
		}
		time.Sleep(1 * time.Second)
	}
}

func runObjectiveAction(args []string, action string) {
	fs := flag.NewFlagSet("objective "+action, flag.ExitOnError)
	hubURL := fs.String("hub", envOr("HYDRA_HUB_URL", ""), "Hub HTTP URL")
	token := fs.String("token", envOr("HYDRA_TOKEN", ""), "Bearer auth token")
	reason := fs.String("reason", "", "Optional reason")
	_ = fs.Parse(args)
	if fs.NArg() < 1 {
		log.Fatalf("Usage: hydra objective %s <objective-id>", action)
	}
	id := fs.Arg(0)
	u, tok := resolveHubClientConfig(*hubURL, *token)
	var body any
	if *reason != "" {
		body = map[string]string{"reason": *reason}
	}
	raw, _, err := hubHTTPJSON(u, tok, http.MethodPost, "/api/v1/objectives/"+id+"/"+action, body)
	if err != nil {
		log.Fatalf("%v", err)
	}
	var o protocol.Objective
	_ = json.Unmarshal(raw, &o)
	fmt.Printf("Objective %s -> %s (rev %d)\n", o.ID, o.State, o.Revision)
}

func runObjectiveSteer(args []string) {
	fs := flag.NewFlagSet("objective steer", flag.ExitOnError)
	hubURL := fs.String("hub", envOr("HYDRA_HUB_URL", ""), "Hub HTTP URL")
	token := fs.String("token", envOr("HYDRA_TOKEN", ""), "Bearer auth token")
	msg := fs.String("message", "", "Steering instruction (required)")
	sender := fs.String("sender", "cli", "Sender name")
	_ = fs.Parse(args)
	if fs.NArg() < 1 || strings.TrimSpace(*msg) == "" {
		log.Fatalf("Usage: hydra objective steer <objective-id> --message \"...\"")
	}
	id := fs.Arg(0)
	u, tok := resolveHubClientConfig(*hubURL, *token)
	raw, _, err := hubHTTPJSON(u, tok, http.MethodPost, "/api/v1/objectives/"+id+"/steer", protocol.SteerObjectiveRequest{
		Sender:  *sender,
		Message: *msg,
	})
	if err != nil {
		log.Fatalf("%v", err)
	}
	var o protocol.Objective
	_ = json.Unmarshal(raw, &o)
	fmt.Printf("Steered objective %s (rev %d)\n", o.ID, o.Revision)
}

func printPrettyJSON(raw []byte) {
	var pretty bytes.Buffer
	if json.Indent(&pretty, raw, "", "  ") == nil {
		fmt.Println(pretty.String())
		return
	}
	fmt.Println(string(raw))
}
