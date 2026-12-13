package config

import (
	"reflect"
	"slices"
	"testing"

	"github.com/yurika0211/luckyagent-runtime/mcpclient"
)

func TestHotFieldsDoNotRequireRestart(t *testing.T) {
	cases := []struct {
		name  string
		group string
		edit  func(*Config)
	}{
		{"soul", "soul_path", func(c *Config) { c.SoulPath = "/tmp/other-soul.md" }},
		{"skills", "skills", func(c *Config) { c.Skills.Dir = "/tmp/skills" }},
		{"media", "media", func(c *Config) { c.TTS.Voice = "nova" }},
		{"computer observe limit", "tools", func(c *Config) { c.Tools.ComputerUse.MaxConsecutiveObserveOnly = 5 }},
		{"midterm expiry", "memory", func(c *Config) { c.Memory.MidTermExpireDays = 30 }},
		{"mcp", "mcp", func(c *Config) {
			c.MCP.Servers = map[string]mcpclient.ServerConfig{"docs": {Command: "echo"}}
		}},
		{"context compaction", "request_runtime", func(c *Config) { c.Context.AutoCompactCooldownTurns = 7 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			oldCfg := DefaultConfig()
			newCfg := cloneConfig(oldCfg)
			tc.edit(newCfg)
			hot, restart := ReloadClassification(oldCfg, newCfg)
			if !slices.Contains(hot, tc.group) {
				t.Fatalf("hot %#v missing %s", hot, tc.group)
			}
			if len(restart) != 0 {
				t.Fatalf("restart %#v", restart)
			}
		})
	}
}

// Nothing re-reads these after start-up, so reporting them as hot would tell
// the user a stale binding (for example the old write roots) was replaced.
func TestStartupBoundFieldsRequireRestart(t *testing.T) {
	cases := []struct {
		name string
		edit func(*Config)
	}{
		{"write roots", func(c *Config) { c.Tools.Filesystem.AllowedWriteRoots = []string{"/tmp/only"} }},
		{"read roots", func(c *Config) { c.Tools.Filesystem.AllowedReadRoots = []string{"/tmp"} }},
		{"computer backend", func(c *Config) { c.Tools.ComputerUse.Enabled = !c.Tools.ComputerUse.Enabled }},
		{"web search", func(c *Config) { c.WebSearch.MaxResults = 3 }},
		{"opencli", func(c *Config) { c.OpenCLI.Command = "other" }},
		{"rag", func(c *Config) { c.RAG.TopK = 9 }},
		{"memory turns", func(c *Config) { c.Memory.ShortTermMaxTurns = 4 }},
		{"memory summaries", func(c *Config) { c.Memory.MidTermMaxSummaries = 4 }},
		{"delegate", func(c *Config) { c.Delegate.TimeoutSeconds = 12 }},
		{"heartbeat", func(c *Config) { c.Autonomy.Heartbeat.IntervalSeconds = 15 }},
		{"proactive", func(c *Config) { c.Proactive.ConfidenceThreshold = 0.4 }},
		{"max tokens", func(c *Config) { c.MaxTokens = c.MaxTokens + 1000 }},
		{"context window", func(c *Config) { c.Context.MaxContextTokens = c.Context.MaxContextTokens + 1000 }},
		{"reserved ratio", func(c *Config) { c.ContextBudget.ReservedRatio = 0.4 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			oldCfg := DefaultConfig()
			newCfg := cloneConfig(oldCfg)
			tc.edit(newCfg)
			if reflect.DeepEqual(oldCfg, newCfg) {
				t.Fatal("fixture did not change the config")
			}
			hot, restart := ReloadClassification(oldCfg, newCfg)
			if len(hot) != 0 {
				t.Fatalf("hot %#v, want none", hot)
			}
			if !slices.Equal(restart, []string{"runtime_services"}) {
				t.Fatalf("restart %#v, want [runtime_services]", restart)
			}
		})
	}
}

func TestRestartFieldsStayRestartRequired(t *testing.T) {
	oldCfg := DefaultConfig()
	newCfg := cloneConfig(oldCfg)
	newCfg.Server.Addr = ":9091"
	newCfg.MsgGateway.Telegram.Token = "changed"
	newCfg.Embedding.Dimension = oldCfg.Embedding.Dimension + 1
	newCfg.Proactive.StorePath = "/tmp/other-proactive.db"
	newCfg.Autonomy.Worker.MaxIterations = 9
	hot, restart := ReloadClassification(oldCfg, newCfg)
	for _, name := range []string{"server", "msg_gateway", "runtime_services"} {
		if !slices.Contains(restart, name) {
			t.Fatalf("restart %#v missing %s", restart, name)
		}
	}
	if slices.Contains(hot, "rag") || slices.Contains(hot, "skills") {
		t.Fatalf("hot %#v", hot)
	}
}

func TestRestartClassificationLeavesLiveBindings(t *testing.T) {
	oldCfg := DefaultConfig()
	liveAddr := oldCfg.Server.Addr
	liveQueue := oldCfg.Autonomy.QueueBuffer
	liveTopK := oldCfg.RAG.TopK
	newCfg := cloneConfig(oldCfg)
	newCfg.Server.Addr = ":1"
	newCfg.Autonomy.QueueBuffer = liveQueue + 32
	newCfg.RAG.TopK = liveTopK + 4
	_, restart := ReloadClassification(oldCfg, newCfg)
	if !slices.Contains(restart, "server") || !slices.Contains(restart, "runtime_services") {
		t.Fatalf("restart %#v", restart)
	}
	if oldCfg.Server.Addr != liveAddr || oldCfg.Autonomy.QueueBuffer != liveQueue || oldCfg.RAG.TopK != liveTopK {
		t.Fatal("classification rewrote the live config")
	}
	// Execution trust is security_mode.json, not a Config field. Classification
	// has no path that widens it.
	if newCfg.Server.Addr == oldCfg.Server.Addr {
		t.Fatal("fixture did not change")
	}
}

func TestLogSettingsRequireRestart(t *testing.T) {
	oldCfg := DefaultConfig()
	newCfg := cloneConfig(oldCfg)
	newCfg.Server.LogLevel = "debug"
	newCfg.Server.LogFormat = "json"
	hot, restart := ReloadClassification(oldCfg, newCfg)
	if len(hot) != 0 || !slices.Equal(restart, []string{"server"}) {
		t.Fatalf("hot %#v restart %#v", hot, restart)
	}
}
