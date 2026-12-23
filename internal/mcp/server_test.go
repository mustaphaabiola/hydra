package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
)

func TestDispatchSchemasAdvertiseTargetFilesAndVerifyCommand(t *testing.T) {
	srv := NewServer("http://127.0.0.1:1", "tok")
	req := `{"jsonrpc":"2.0","id":1,"method":"tools/list"}` + "\n"
	var out bytes.Buffer
	if err := srv.ServeStdio(context.Background(), bytes.NewBufferString(req), &out); err != nil {
		t.Fatalf("serve stdio: %v", err)
	}

	var resp struct {
		Result struct {
			Tools []struct {
				Name        string         `json:"name"`
				InputSchema map[string]any `json:"inputSchema"`
			} `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal(out.Bytes(), &resp); err != nil {
		t.Fatalf("decode tools/list: %v", err)
	}

	seen := map[string]bool{}
	for _, tool := range resp.Result.Tools {
		switch tool.Name {
		case "dispatch_task":
			seen[tool.Name] = true
			props := tool.InputSchema["properties"].(map[string]any)
			if _, ok := props["target_files"]; !ok {
				t.Fatalf("dispatch_task missing target_files in schema")
			}
			if _, ok := props["verify_command"]; !ok {
				t.Fatalf("dispatch_task missing verify_command in schema")
			}
		case "dispatch_dag":
			seen[tool.Name] = true
			props := tool.InputSchema["properties"].(map[string]any)
			tasksProp := props["tasks"].(map[string]any)
			itemProps := tasksProp["items"].(map[string]any)["properties"].(map[string]any)
			if _, ok := itemProps["target_files"]; !ok {
				t.Fatalf("dispatch_dag task item missing target_files in schema")
			}
			if _, ok := itemProps["verify_command"]; !ok {
				t.Fatalf("dispatch_dag task item missing verify_command in schema")
			}
		}
	}
	if !seen["dispatch_task"] || !seen["dispatch_dag"] {
		t.Fatalf("missing expected dispatch tools in tools/list: %+v", seen)
	}
}
