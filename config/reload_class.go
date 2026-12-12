package config

import "reflect"

func appendUnique(dst []string, name string) []string {
	for _, existing := range dst {
		if existing == name {
			return dst
		}
	}
	return append(dst, name)
}

func serverNeedsRestart(oldCfg, newCfg ServerConfig) bool {
	oldCopy, newCopy := oldCfg, newCfg
	oldCopy.LogLevel, newCopy.LogLevel = "", ""
	oldCopy.LogFormat, newCopy.LogFormat = "", ""
	return !reflect.DeepEqual(oldCopy, newCopy)
}

func embeddingNeedsRestart(oldCfg, newCfg EmbeddingConfig) bool {
	return oldCfg.Model != newCfg.Model || oldCfg.Dimension != newCfg.Dimension || oldCfg.APIKey != newCfg.APIKey || oldCfg.APIBase != newCfg.APIBase
}

func memoryNeedsRestart(oldCfg, newCfg MemoryConfig) bool {
	return oldCfg.Backend != newCfg.Backend || oldCfg.Tidal.StorePath != newCfg.Tidal.StorePath
}

func autonomyNeedsRestart(oldCfg, newCfg AutonomyConfig) bool {
	oldCopy, newCopy := oldCfg, newCfg
	oldCopy.Heartbeat, newCopy.Heartbeat = AutonomyHeartbeatConfig{}, AutonomyHeartbeatConfig{}
	return !reflect.DeepEqual(oldCopy, newCopy)
}

func proactiveNeedsRestart(oldCfg, newCfg ProactiveConfig) bool {
	return oldCfg.StorePath != newCfg.StorePath || oldCfg.Controller != newCfg.Controller
}

// classifyReload splits a config change into fields the next request can read
// and fields that keep their current process binding until restart.
// A group is named once. Storage paths, embedding identity, listener
// addresses, gateway leases and worker-pool shape stay restart-required.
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
	if oldCfg.MaxTokens != newCfg.MaxTokens || oldCfg.Temperature != newCfg.Temperature || !reflect.DeepEqual(oldCfg.Limits, newCfg.Limits) || !reflect.DeepEqual(oldCfg.Retry, newCfg.Retry) || !reflect.DeepEqual(oldCfg.CircuitBreaker, newCfg.CircuitBreaker) || !reflect.DeepEqual(oldCfg.RateLimit, newCfg.RateLimit) || !reflect.DeepEqual(oldCfg.Context, newCfg.Context) || !reflect.DeepEqual(oldCfg.Agent, newCfg.Agent) || !reflect.DeepEqual(oldCfg.ModelRouter, newCfg.ModelRouter) || !reflect.DeepEqual(oldCfg.Hooks, newCfg.Hooks) || !reflect.DeepEqual(oldCfg.ToolTrace, newCfg.ToolTrace) || oldCfg.StreamMode != newCfg.StreamMode || !reflect.DeepEqual(oldCfg.ContextBudget, newCfg.ContextBudget) {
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
	if !reflect.DeepEqual(oldCfg.WebSearch, newCfg.WebSearch) || !reflect.DeepEqual(oldCfg.OpenCLI, newCfg.OpenCLI) {
		hotReloaded = append(hotReloaded, "external_tools")
	}
	if !reflect.DeepEqual(oldCfg.Tools, newCfg.Tools) {
		hotReloaded = append(hotReloaded, "tools")
	}
	if !reflect.DeepEqual(oldCfg.RAG, newCfg.RAG) {
		hotReloaded = append(hotReloaded, "rag")
	}
	if !memoryNeedsRestart(oldCfg.Memory, newCfg.Memory) && !reflect.DeepEqual(oldCfg.Memory, newCfg.Memory) {
		hotReloaded = append(hotReloaded, "memory")
	}
	if !reflect.DeepEqual(oldCfg.Delegate, newCfg.Delegate) {
		hotReloaded = append(hotReloaded, "delegate")
	}
	if !reflect.DeepEqual(oldCfg.Autonomy.Heartbeat, newCfg.Autonomy.Heartbeat) || (!proactiveNeedsRestart(oldCfg.Proactive, newCfg.Proactive) && !reflect.DeepEqual(oldCfg.Proactive, newCfg.Proactive)) {
		hotReloaded = append(hotReloaded, "background_policy")
	}
	if !reflect.DeepEqual(oldCfg.MCP, newCfg.MCP) {
		hotReloaded = append(hotReloaded, "mcp")
	}
	if oldCfg.Server.LogLevel != newCfg.Server.LogLevel || oldCfg.Server.LogFormat != newCfg.Server.LogFormat {
		hotReloaded = append(hotReloaded, "server_log")
	}

	if serverNeedsRestart(oldCfg.Server, newCfg.Server) {
		restartRequired = append(restartRequired, "server")
	}
	if !reflect.DeepEqual(oldCfg.MsgGateway, newCfg.MsgGateway) {
		restartRequired = append(restartRequired, "msg_gateway")
	}
	if embeddingNeedsRestart(oldCfg.Embedding, newCfg.Embedding) || memoryNeedsRestart(oldCfg.Memory, newCfg.Memory) || proactiveNeedsRestart(oldCfg.Proactive, newCfg.Proactive) || !reflect.DeepEqual(oldCfg.Extra, newCfg.Extra) {
		restartRequired = append(restartRequired, "runtime_services")
	}
	if autonomyNeedsRestart(oldCfg.Autonomy, newCfg.Autonomy) {
		restartRequired = appendUnique(restartRequired, "runtime_services")
	}
	return hotReloaded, restartRequired
}
