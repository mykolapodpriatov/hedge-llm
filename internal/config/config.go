// Package config loads hedge-llm configuration from a JSON file with
// environment-variable overrides, validates it, and builds the runtime backend
// set. The config is hand-parsed with encoding/json (no external deps).
package config

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"hedge-llm/internal/backend"
	"hedge-llm/internal/policy"
)

// BackendConfig describes one upstream backend.
type BackendConfig struct {
	// Name is a stable identifier (metrics labels, logs). Required, unique.
	Name string `json:"name"`
	// BaseURL is the OpenAI-compatible root, e.g. "https://api.openai.com/v1".
	BaseURL string `json:"base_url"`
	// APIKeyEnv names an environment variable holding the API key (the key
	// itself is never stored in the config file). Optional (e.g. local Ollama).
	APIKeyEnv string `json:"api_key_env"`
	// Model is the upstream model name to request.
	Model string `json:"model"`
	// CostPerRequest is the relative speculative cost used by the cost ceiling.
	CostPerRequest float64 `json:"cost_per_request"`
	// Shadow starts this backend and records its first-token latency, but its
	// tokens are never the client response.
	Shadow bool `json:"shadow"`
}

// PolicyConfig is the JSON representation of a hedge policy (milliseconds for
// the delay, to keep the file human-friendly).
type PolicyConfig struct {
	FireAfterMS      int     `json:"fire_after_ms"`
	MaxInFlight      int     `json:"max_in_flight"`
	CostCeiling      float64 `json:"cost_ceiling"`
	RequestTimeoutMS int     `json:"request_timeout_ms"`
	// LossCooldownN is consecutive losses that trip a backend into cooldown.
	// 0 disables (the backend is still fired every request).
	LossCooldownN int `json:"loss_cooldown_n"`
	// LossCooldownMS is how long a tripped backend is skipped, in milliseconds.
	LossCooldownMS int `json:"loss_cooldown_ms"`
}

// PolicyOverride is a partial hedge policy applied on top of the default
// policy for one requested model. Every field is a pointer so that "absent"
// and "set to zero" stay distinguishable: a nil field inherits the default,
// while an explicit 0 turns the corresponding gate off.
//
// Only the four per-request knobs are overridable. loss_cooldown_n and
// loss_cooldown_ms stay engine-wide because the consecutive-loss book is
// shared across every model a backend serves, so a per-model cooldown would
// have ambiguous semantics.
type PolicyOverride struct {
	FireAfterMS      *int     `json:"fire_after_ms,omitempty"`
	MaxInFlight      *int     `json:"max_in_flight,omitempty"`
	CostCeiling      *float64 `json:"cost_ceiling,omitempty"`
	RequestTimeoutMS *int     `json:"request_timeout_ms,omitempty"`
}

// AdaptiveConfig controls adaptive latency-aware timing.
type AdaptiveConfig struct {
	// Enabled turns on adaptive fire-after (off by default → static FireAfter).
	Enabled bool `json:"enabled"`
	// Window is the per-backend latency sample window size (0 → default).
	Window int `json:"window"`
	// MinSamples is how many samples a backend needs before its suggestion is
	// used instead of the static FireAfter (0 → default of 10).
	MinSamples int `json:"min_samples"`
}

// Config is the top-level hedge-llm configuration.
type Config struct {
	// ListenAddr is the HTTP listen address, e.g. ":8080".
	ListenAddr string `json:"listen_addr"`
	// Backends is the ordered list of backends; the first is the primary.
	Backends []BackendConfig `json:"backends"`
	// Policy is the default hedge policy.
	Policy PolicyConfig `json:"policy"`
	// PolicyOverrides maps a requested model name to a partial policy merged
	// over Policy for requests naming that model. A model with no entry uses
	// Policy unchanged, so an existing config without this key behaves
	// exactly as before.
	PolicyOverrides map[string]PolicyOverride `json:"policy_overrides,omitempty"`
	// Adaptive configures adaptive timing.
	Adaptive AdaptiveConfig `json:"adaptive"`
	// ListenAPIKeyEnv optionally names an environment variable holding the
	// daemon's own inbound API key (the key itself is never stored in the
	// config file, same convention as BackendConfig.APIKeyEnv). When set and
	// the named variable holds a non-empty value, /v1/chat/completions
	// requires a matching "Authorization: Bearer <key>" header and rejects
	// everything else with 401. Unset/empty (the default) keeps today's open
	// behavior, so existing deployments need no changes.
	ListenAPIKeyEnv string `json:"listen_api_key_env"`
}

// Default returns a Config with sensible defaults and no backends.
func Default() Config {
	return Config{
		ListenAddr: ":8080",
		Policy: PolicyConfig{
			FireAfterMS:      250,
			MaxInFlight:      2,
			CostCeiling:      0,
			RequestTimeoutMS: 0,
		},
		Adaptive: AdaptiveConfig{Enabled: false, Window: 128, MinSamples: 10},
	}
}

// ListenAPIKey resolves the daemon's own inbound API key from
// ListenAPIKeyEnv, if configured. It returns "" — meaning inbound auth is
// disabled — when ListenAPIKeyEnv is empty or the named environment variable
// is unset/empty, so a bare "the name is set but nothing exports it yet"
// deployment fails open rather than locking every client out.
func (c Config) ListenAPIKey() string {
	if strings.TrimSpace(c.ListenAPIKeyEnv) == "" {
		return ""
	}
	return os.Getenv(c.ListenAPIKeyEnv)
}

// HedgePolicy converts the JSON policy into a runtime policy.HedgePolicy.
func (c Config) HedgePolicy() policy.HedgePolicy {
	return policy.HedgePolicy{
		FireAfter:      time.Duration(c.Policy.FireAfterMS) * time.Millisecond,
		MaxInFlight:    c.Policy.MaxInFlight,
		CostCeiling:    c.Policy.CostCeiling,
		RequestTimeout: time.Duration(c.Policy.RequestTimeoutMS) * time.Millisecond,
		LossCooldownN:  c.Policy.LossCooldownN,
		LossCooldown:   time.Duration(c.Policy.LossCooldownMS) * time.Millisecond,
	}
}

// HedgePolicyFor returns the runtime policy for a requested model: the default
// policy with that model's override merged over it. An unknown or empty model
// yields the default policy unchanged.
func (c Config) HedgePolicyFor(model string) policy.HedgePolicy {
	base := c.HedgePolicy()
	ov, ok := c.PolicyOverrides[model]
	if !ok {
		return base
	}
	return ov.apply(base)
}

// HasPolicyOverrides reports whether any per-model override is configured.
// main uses it to decide whether the engine needs a per-request policy func at
// all, keeping the single-policy path allocation-free.
func (c Config) HasPolicyOverrides() bool { return len(c.PolicyOverrides) > 0 }

// apply merges the override over base, leaving fields the override does not
// name untouched.
func (o PolicyOverride) apply(base policy.HedgePolicy) policy.HedgePolicy {
	if o.FireAfterMS != nil {
		base.FireAfter = time.Duration(*o.FireAfterMS) * time.Millisecond
	}
	if o.MaxInFlight != nil {
		base.MaxInFlight = *o.MaxInFlight
	}
	if o.CostCeiling != nil {
		base.CostCeiling = *o.CostCeiling
	}
	if o.RequestTimeoutMS != nil {
		base.RequestTimeout = time.Duration(*o.RequestTimeoutMS) * time.Millisecond
	}
	return base
}

// Load reads, env-overrides, and validates configuration from the given file
// path. If path is empty, defaults plus environment overrides are used (useful
// for fully env-driven deployments, though at least one backend is still
// required to pass validation).
func Load(path string) (Config, error) {
	cfg := Default()
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return Config{}, fmt.Errorf("hedge-llm: read config %q: %w", path, err)
		}
		// Decode onto the defaults so omitted fields keep their default values.
		if err := json.Unmarshal(data, &cfg); err != nil {
			return Config{}, fmt.Errorf("hedge-llm: parse config %q: %w", path, err)
		}
	}
	if err := applyEnvOverrides(&cfg); err != nil {
		return Config{}, err
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// applyEnvOverrides applies HEDGE_LLM_* environment overrides for the scalar,
// operationally-relevant settings. Backend lists are file-driven. A numeric
// override that fails to parse is reported as an error rather than silently
// dropped, so an operator typo surfaces at startup instead of masquerading as
// the default value.
func applyEnvOverrides(cfg *Config) error {
	if v := os.Getenv("HEDGE_LLM_LISTEN_ADDR"); v != "" {
		cfg.ListenAddr = v
	}
	if v := os.Getenv("HEDGE_LLM_FIRE_AFTER_MS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("hedge-llm: config: HEDGE_LLM_FIRE_AFTER_MS=%q is not an integer: %w", v, err)
		}
		cfg.Policy.FireAfterMS = n
	}
	if v := os.Getenv("HEDGE_LLM_MAX_IN_FLIGHT"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("hedge-llm: config: HEDGE_LLM_MAX_IN_FLIGHT=%q is not an integer: %w", v, err)
		}
		cfg.Policy.MaxInFlight = n
	}
	if v := os.Getenv("HEDGE_LLM_COST_CEILING"); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return fmt.Errorf("hedge-llm: config: HEDGE_LLM_COST_CEILING=%q is not a number: %w", v, err)
		}
		cfg.Policy.CostCeiling = f
	}
	if v := os.Getenv("HEDGE_LLM_REQUEST_TIMEOUT_MS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("hedge-llm: config: HEDGE_LLM_REQUEST_TIMEOUT_MS=%q is not an integer: %w", v, err)
		}
		cfg.Policy.RequestTimeoutMS = n
	}
	if v := os.Getenv("HEDGE_LLM_ADAPTIVE"); v != "" {
		cfg.Adaptive.Enabled = isTruthy(v)
	}
	// HEDGE_LLM_API_KEY is the convenience zero-config path: point
	// ListenAPIKeyEnv at it (rather than copying its value into Config) so the
	// actual key still never lives on the struct, matching the
	// never-store-secrets-in-config convention used for backend keys.
	if v := os.Getenv("HEDGE_LLM_API_KEY"); v != "" {
		cfg.ListenAPIKeyEnv = "HEDGE_LLM_API_KEY"
	}
	return nil
}

func isTruthy(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

// Validate checks the configuration for operational sanity and returns a clear
// error describing the first problem found.
func (c Config) Validate() error {
	if strings.TrimSpace(c.ListenAddr) == "" {
		return fmt.Errorf("hedge-llm: config: listen_addr must not be empty")
	}
	if len(c.Backends) == 0 {
		return fmt.Errorf("hedge-llm: config: at least one backend is required")
	}
	seen := make(map[string]bool, len(c.Backends))
	for i, b := range c.Backends {
		if strings.TrimSpace(b.Name) == "" {
			return fmt.Errorf("hedge-llm: config: backend[%d] has an empty name", i)
		}
		if seen[b.Name] {
			return fmt.Errorf("hedge-llm: config: duplicate backend name %q", b.Name)
		}
		seen[b.Name] = true
		if strings.TrimSpace(b.BaseURL) == "" {
			return fmt.Errorf("hedge-llm: config: backend %q has an empty base_url", b.Name)
		}
		if strings.TrimSpace(b.Model) == "" {
			return fmt.Errorf("hedge-llm: config: backend %q has an empty model", b.Name)
		}
		if b.CostPerRequest < 0 {
			return fmt.Errorf("hedge-llm: config: backend %q has negative cost_per_request", b.Name)
		}
	}
	if c.Policy.FireAfterMS < 0 {
		return fmt.Errorf("hedge-llm: config: policy.fire_after_ms must be >= 0")
	}
	if c.Policy.MaxInFlight < 1 {
		return fmt.Errorf("hedge-llm: config: policy.max_in_flight must be >= 1")
	}
	if c.Policy.CostCeiling < 0 {
		return fmt.Errorf("hedge-llm: config: policy.cost_ceiling must be >= 0")
	}
	if c.Policy.RequestTimeoutMS < 0 {
		return fmt.Errorf("hedge-llm: config: policy.request_timeout_ms must be >= 0")
	}
	if c.Policy.LossCooldownN < 0 {
		return fmt.Errorf("hedge-llm: config: policy.loss_cooldown_n must be >= 0")
	}
	if c.Policy.LossCooldownMS < 0 {
		return fmt.Errorf("hedge-llm: config: policy.loss_cooldown_ms must be >= 0")
	}
	// Per-model overrides are validated on the MERGED result, so an override
	// is held to exactly the same bounds as the default policy and an operator
	// cannot smuggle max_in_flight=0 past the check by only naming that field.
	// Sorting the keys keeps the reported error stable for a given config.
	for _, model := range sortedKeys(c.PolicyOverrides) {
		merged := c.PolicyOverrides[model].apply(c.HedgePolicy())
		if strings.TrimSpace(model) == "" {
			return fmt.Errorf("hedge-llm: config: policy_overrides has an empty model key")
		}
		if merged.FireAfter < 0 {
			return fmt.Errorf("hedge-llm: config: policy_overrides[%q].fire_after_ms must be >= 0", model)
		}
		if merged.MaxInFlight < 1 {
			return fmt.Errorf("hedge-llm: config: policy_overrides[%q].max_in_flight must be >= 1", model)
		}
		if merged.CostCeiling < 0 {
			return fmt.Errorf("hedge-llm: config: policy_overrides[%q].cost_ceiling must be >= 0", model)
		}
		if merged.RequestTimeout < 0 {
			return fmt.Errorf("hedge-llm: config: policy_overrides[%q].request_timeout_ms must be >= 0", model)
		}
	}
	if c.Adaptive.Window < 0 {
		return fmt.Errorf("hedge-llm: config: adaptive.window must be >= 0")
	}
	if c.Adaptive.MinSamples < 0 {
		return fmt.Errorf("hedge-llm: config: adaptive.min_samples must be >= 0")
	}
	return nil
}

// sortedKeys returns the map's keys in lexical order.
func sortedKeys(m map[string]PolicyOverride) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// BuildBackends constructs the runtime backend set from the config, resolving
// API keys from the named environment variables. The supplied http.Client is
// shared by all HTTP backends (nil → each backend builds a default client).
func (c Config) BuildBackends(client *http.Client) []backend.Backend {
	out := make([]backend.Backend, 0, len(c.Backends))
	for _, b := range c.Backends {
		key := ""
		if b.APIKeyEnv != "" {
			key = os.Getenv(b.APIKeyEnv)
		}
		httpBackend := backend.NewHTTPBackend(b.Name, b.BaseURL, key, b.Model, b.CostPerRequest, client)
		httpBackend.IsShadow = b.Shadow
		out = append(out, httpBackend)
	}
	return out
}
