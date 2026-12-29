package main

import (
	"context"
	"debug/buildinfo"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestServerReportsTheVersionItWasBuiltAs(t *testing.T) {
	cases := []struct {
		name  string
		flags []string
		want  func(t *testing.T, binary string) string
	}{
		{"go build in a checkout", nil, stampedVersion},
		{"release build", []string{"-ldflags", "-X main.version=9.8.7"}, func(*testing.T, string) string { return "9.8.7" }},
		{"build without version control data", []string{"-buildvcs=false"}, func(*testing.T, string) string { return "dev" }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			binary := filepath.Join(t.TempDir(), "multigres-mcp")
			build := exec.Command("go", append(append([]string{"build"}, c.flags...), "-o", binary, ".")...)
			if out, err := build.CombinedOutput(); err != nil {
				t.Fatalf("build: %v\n%s", err, out)
			}
			want := c.want(t, binary)
			if got := reportedVersion(t, binary); got != want {
				t.Errorf("serverInfo version %q, want %q", got, want)
			}
		})
	}
}

func stampedVersion(t *testing.T, binary string) string {
	t.Helper()
	info, err := buildinfo.ReadFile(binary)
	if err != nil {
		t.Fatal(err)
	}
	if info.Main.Version == "" || info.Main.Version == "(devel)" {
		t.Skipf("go stamped no module version in this checkout: %q", info.Main.Version)
	}
	return info.Main.Version
}

func reportedVersion(t *testing.T, binary string) string {
	t.Helper()
	return connect(t, binary).InitializeResult().ServerInfo.Version
}

func TestServerAnswersAfterAStatementThatWouldEndIt(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "multigres-mcp")
	if out, err := exec.Command("go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	crashesParser := `SELECT relname COLLATE "C" IS NOT NULL FROM pg_class`
	cases := []struct{ name, tool, sql, advice string }{
		{"parser crash in execute_sql", "execute_sql", crashesParser, `(name COLLATE "C") IS NULL`},
		{"parser crash in explain_query", "explain_query", crashesParser, `(name COLLATE "C") IS NULL`},
		{"parser crash in execute_write_sql", "execute_write_sql", crashesParser, `(name COLLATE "C") IS NULL`},
		{"stack overflow", "execute_sql", "SELECT 1" + strings.Repeat("+1", 6_000_000), "nested more than 100000 levels"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			session := connect(t, binary, "--access-mode", "unrestricted")
			result, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: c.tool, Arguments: map[string]any{"sql": c.sql}})
			if err != nil {
				t.Fatalf("the server gave no answer: %v", err)
			}
			text := result.Content[0].(*mcp.TextContent).Text
			if !result.IsError || !strings.Contains(text, "the statement was not sent") || !strings.Contains(text, c.advice) {
				t.Errorf("answer (isError %t):\n%s", result.IsError, text)
			}
			if _, err := session.ListTools(context.Background(), nil); err != nil {
				t.Errorf("the server does not answer the next request: %v", err)
			}
		})
	}
}

func connect(t *testing.T, binary string, args ...string) *mcp.ClientSession {
	t.Helper()
	cmd := exec.Command(binary, args...)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"), "DATABASE_URI=postgres://nobody@127.0.0.1:1/nothing"}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	session, err := mcp.NewClient(&mcp.Implementation{Name: "multigres-mcp-test"}, nil).Connect(ctx, &mcp.CommandTransport{Command: cmd}, nil)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return session
}
