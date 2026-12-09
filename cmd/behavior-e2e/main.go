package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/yurika0211/luckyagent-runtime/proactive/behavior"
)

func main() {
	home := os.Getenv("LUCKYAGENT_E2E_HOME")
	token := os.Getenv("LUCKYAGENT_BEHAVIOR_TOKEN")
	if home == "" || token == "" {
		fmt.Fprintln(os.Stderr, "LUCKYAGENT_E2E_HOME and LUCKYAGENT_BEHAVIOR_TOKEN are required")
		os.Exit(2)
	}
	if err := os.MkdirAll(home+"/runtime", 0o700); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	store, err := behavior.Open(home + "/runtime/behavior.db")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	collector, err := behavior.NewCollector(store, &behavior.Filter{SensitiveApps: map[string]bool{"keepassxc": true}}, nil, time.Hour)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	model := &behavior.ProviderModel{
		Provider:    &behavior.RecordingFileProvider{Path: os.Getenv("LUCKYAGENT_BEHAVIOR_E2E_PROVIDER")},
		Store:       store,
		IntentValid: time.Hour,
	}
	size, tokens, conc := envInt("LUCKYAGENT_BEHAVIOR_E2E_BATCH", 1), envInt("LUCKYAGENT_BEHAVIOR_E2E_TOKEN_LIMIT", 1000), 1
	ttl, valid, task := time.Hour, time.Hour, 24*time.Hour
	controller, err := behavior.NewController(store, behavior.Settings{
		Enabled: true, BatchSize: &size, EventTTL: &ttl, IntentValid: &valid,
		TaskValidity: &task, DailyTokenLimit: &tokens, BackgroundMaxConcurrency: &conc,
	}, model, nil, "e2e-user")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	controller.SetReservation(32, 256)
	if err := store.SetUpload(context.Background(), "e2e-user", true, time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	controller.SetIngress(&behavior.Ingress{
		Collector: collector, Store: store, ScopeID: "e2e-user", Token: token,
	}, "127.0.0.1:8766")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := controller.Start(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	_ = json.NewEncoder(os.Stdout).Encode(map[string]string{"status": "listening", "addr": controller.Addr()})
	<-ctx.Done()
}

func envInt(key string, fallback int) int {
	raw := os.Getenv(key)
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return fallback
	}
	return n
}
