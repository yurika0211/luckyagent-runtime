package config

import (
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
		{"search", "external_tools", func(c *Config) { c.WebSearch.MaxResults = 3 }},
		{"tools", "tools", func(c *Config) { c.Tools.Filesystem.AllowedReadRoots = []string{"/tmp"} }},
		{"rag", "rag", func(c *Config) { c.RAG.TopK = 9 }},
		{"memory", "memory", func(c *Config) { c.Memory.ShortTermMaxTurns = 4 }},
		{"delegate", "delegate", func(c *Config) { c.Delegate.TimeoutSeconds = 12 }},
		{"heartbeat", "background_policy", func(c *Config) { c.Autonomy.Heartbeat.IntervalSeconds = 15 }},
		{"proactive", "background_policy", func(c *Config) { c.Proactive.ConfidenceThreshold = 0.4 }},
		{"mcp", "mcp", func(c *Config) {
			c.MCP.Servers = map[string]mcpclient.ServerConfig{"docs": {Command: "echo"}}
		}},
		{"log", "server_log", func(c *Config) { c.Server.LogLevel = "debug" }},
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
			if slices.Contains(restart, "runtime_services") || slices.Contains(restart, "server") {
				t.Fatalf("restart %#v", restart)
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

func TestLogLevelChangeDoesNotRestartServer(t *testing.T) {
	oldCfg := DefaultConfig()
	newCfg := cloneConfig(oldCfg)
	newCfg.Server.LogLevel = "debug"
	newCfg.Server.LogFormat = "json"
	hot, restart := ReloadClassification(oldCfg, newCfg)
	if !slices.Contains(hot, "server_log") || len(restart) != 0 {
		t.Fatalf("hot %#v restart %#v", hot, restart)
	}
}
