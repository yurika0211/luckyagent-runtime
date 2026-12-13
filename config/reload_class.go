package config

import (
	"reflect"
	"slices"
)

func embeddingNeedsRestart(oldCfg, newCfg EmbeddingConfig) bool {
	return oldCfg.Model != newCfg.Model || oldCfg.Dimension != newCfg.Dimension || oldCfg.APIKey != newCfg.APIKey || oldCfg.APIBase != newCfg.APIBase
}

// The helpers below split a section into the fields a running process re-reads
// and the fields that were copied into a service when it started. Only the
// re-read fields are reported as hot.

// midterm_expire_days is the one memory field read on each maintenance run.
func memoryNeedsRestart(oldCfg, newCfg MemoryConfig) bool {
	oldCfg.MidTermExpireDays, newCfg.MidTermExpireDays = 0, 0
	return !reflect.DeepEqual(oldCfg, newCfg)
}

// MaxConsecutiveObserveOnly is read from the live snapshot on each computer
// observation. Filesystem roots, computer backend and capture settings are
// copied into tool services when they are built.
func toolsNeedRestart(oldCfg, newCfg ToolsConfig) bool {
	if !slices.Equal(oldCfg.Filesystem.AllowedReadRoots, newCfg.Filesystem.AllowedReadRoots) || !slices.Equal(oldCfg.Filesystem.AllowedWriteRoots, newCfg.Filesystem.AllowedWriteRoots) {
		return true
	}
	oldCfg.Filesystem, newCfg.Filesystem = FilesystemToolConfig{}, FilesystemToolConfig{}
	oldCfg.ComputerUse.MaxConsecutiveObserveOnly, newCfg.ComputerUse.MaxConsecutiveObserveOnly = 0, 0
	return !reflect.DeepEqual(oldCfg, newCfg)
}

// The context window is built once from max_tokens, context.max_context_tokens
// and context_budget.reserved_ratio. The other context settings are read live.
func contextWindowNeedsRestart(oldCfg, newCfg *Config) bool {
	return oldCfg.MaxTokens != newCfg.MaxTokens || oldCfg.Context.MaxContextTokens != newCfg.Context.MaxContextTokens || oldCfg.ContextBudget.ReservedRatio != newCfg.ContextBudget.ReservedRatio
}

// requestRuntimeChanged ignores the context-window fields, which cannot be
// applied without a restart.
func requestRuntimeChanged(oldCfg, newCfg *Config) bool {
	a, b := *oldCfg, *newCfg
	a.MaxTokens, b.MaxTokens = 0, 0
	a.Context.MaxContextTokens, b.Context.MaxContextTokens = 0, 0
	a.ContextBudget.ReservedRatio, b.ContextBudget.ReservedRatio = 0, 0
	return a.Temperature != b.Temperature || !reflect.DeepEqual(a.Limits, b.Limits) || !reflect.DeepEqual(a.Retry, b.Retry) || !reflect.DeepEqual(a.CircuitBreaker, b.CircuitBreaker) || !reflect.DeepEqual(a.RateLimit, b.RateLimit) || !reflect.DeepEqual(a.Context, b.Context) || !reflect.DeepEqual(a.Agent, b.Agent) || !reflect.DeepEqual(a.ModelRouter, b.ModelRouter) || !reflect.DeepEqual(a.Hooks, b.Hooks) || !reflect.DeepEqual(a.ToolTrace, b.ToolTrace) || a.StreamMode != b.StreamMode || !reflect.DeepEqual(a.ContextBudget, b.ContextBudget)
}

// classifyReload splits a config change into fields a running process applies
// and fields that keep their start-up binding until restart. A group is named
// once. A field is hot only when the application reads the live snapshot or
// rebuilds its consumer on reload: provider and middleware, hooks, media,
// MCP servers, SOUL.md and skills, plus the few live-read fields named in the
// helpers above. Everything copied into a service at start-up, such as tool
// policy, search and OpenCLI, RAG, memory stores, delegate, autonomy,
// proactive and the log setup, is restart-required under runtime_services.
func classifyReload(oldCfg, newCfg *Config) (hotReloaded, restartRequired []string) {
	if oldCfg == nil || newCfg == nil {
		return nil, nil
	}
	if !reflect.DeepEqual(oldCfg.LlmProvider, newCfg.LlmProvider) || oldCfg.APIKey != newCfg.APIKey || oldCfg.APIBase != newCfg.APIBase || !reflect.DeepEqual(oldCfg.ExtraHeaders, newCfg.ExtraHeaders) || !reflect.DeepEqual(oldCfg.Models, newCfg.Models) {
		hotReloaded = append(hotReloaded, "llm_provider")
	}
	if !reflect.DeepEqual(oldCfg.Fallbacks, newCfg.Fallbacks) || !reflect.DeepEqual(oldCfg.CustomModels, newCfg.CustomModels) {
		hotReloaded = append(hotReloaded, "provider_runtime")
	}
	if requestRuntimeChanged(oldCfg, newCfg) {
		hotReloaded = append(hotReloaded, "request_runtime")
	}
	if oldCfg.SoulPath != newCfg.SoulPath {
		hotReloaded = append(hotReloaded, "soul_path")
	}
	if !reflect.DeepEqual(oldCfg.Skills, newCfg.Skills) {
		hotReloaded = append(hotReloaded, "skills")
	}
	if !reflect.DeepEqual(oldCfg.Multimodal, newCfg.Multimodal) || !reflect.DeepEqual(oldCfg.ImageGeneration, newCfg.ImageGeneration) || !reflect.DeepEqual(oldCfg.TTS, newCfg.TTS) {
		hotReloaded = append(hotReloaded, "media")
	}
	if oldCfg.Tools.ComputerUse.MaxConsecutiveObserveOnly != newCfg.Tools.ComputerUse.MaxConsecutiveObserveOnly {
		hotReloaded = append(hotReloaded, "tools")
	}
	if oldCfg.Memory.MidTermExpireDays != newCfg.Memory.MidTermExpireDays {
		hotReloaded = append(hotReloaded, "memory")
	}
	if !reflect.DeepEqual(oldCfg.MCP, newCfg.MCP) {
		hotReloaded = append(hotReloaded, "mcp")
	}

	if !reflect.DeepEqual(oldCfg.Server, newCfg.Server) {
		restartRequired = append(restartRequired, "server")
	}
	if !reflect.DeepEqual(oldCfg.MsgGateway, newCfg.MsgGateway) {
		restartRequired = append(restartRequired, "msg_gateway")
	}
	if embeddingNeedsRestart(oldCfg.Embedding, newCfg.Embedding) ||
		memoryNeedsRestart(oldCfg.Memory, newCfg.Memory) ||
		toolsNeedRestart(oldCfg.Tools, newCfg.Tools) ||
		contextWindowNeedsRestart(oldCfg, newCfg) ||
		!reflect.DeepEqual(oldCfg.WebSearch, newCfg.WebSearch) ||
		!reflect.DeepEqual(oldCfg.OpenCLI, newCfg.OpenCLI) ||
		!reflect.DeepEqual(oldCfg.RAG, newCfg.RAG) ||
		!reflect.DeepEqual(oldCfg.Delegate, newCfg.Delegate) ||
		!reflect.DeepEqual(oldCfg.Autonomy, newCfg.Autonomy) ||
		!reflect.DeepEqual(oldCfg.Proactive, newCfg.Proactive) ||
		!reflect.DeepEqual(oldCfg.Extra, newCfg.Extra) {
		restartRequired = append(restartRequired, "runtime_services")
	}
	return hotReloaded, restartRequired
}
