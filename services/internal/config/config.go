// Package config holds the lab's configuration schema (mirroring
// configs/system.yaml) and a hot-swappable holder so policies can be
// changed at runtime by the experiment runner or the dashboard.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	"gopkg.in/yaml.v3"
)

// Config is the full system configuration. Every service receives the same
// document and reads only the sections it needs; this keeps a single source
// of truth (rejected alternative: one file per service, which drifts).
type Config struct {
	Seed        int64          `yaml:"seed" json:"seed"`
	Keys        Keys           `yaml:"keys" json:"keys"`
	Client      Client         `yaml:"client" json:"client"`
	Gateway     Gateway        `yaml:"gateway" json:"gateway"`
	App         App            `yaml:"app" json:"app"`
	Cache       Cache          `yaml:"cache" json:"cache"`
	DB          DB             `yaml:"db" json:"db"`
	Mitigations Mitigations    `yaml:"mitigations" json:"mitigations"`
	Policies    Policies       `yaml:"policies" json:"policies"`
	Sim         map[string]any `yaml:"sim" json:"sim"` // simulator-only; ignored here
}

// Keys describes the workload's key popularity.
type Keys struct {
	HotKeys      int     `yaml:"hot_keys" json:"hot_keys"`
	ZipfS        float64 `yaml:"zipf_s" json:"zipf_s"`
	ColdFraction float64 `yaml:"cold_fraction" json:"cold_fraction"`
}

// Client is the load generator's per-request behaviour.
type Client struct {
	DeadlineMs          int    `yaml:"deadline_ms" json:"deadline_ms"`
	AttemptTimeoutMs    int    `yaml:"attempt_timeout_ms" json:"attempt_timeout_ms"`
	MaxAttempts         int    `yaml:"max_attempts" json:"max_attempts"`
	CircuitBreakerScope string `yaml:"circuit_breaker_scope" json:"circuit_breaker_scope"`
}

// HealthCheck configures the gateway's active health checking.
type HealthCheck struct {
	IntervalMs         int `yaml:"interval_ms" json:"interval_ms"`
	TimeoutMs          int `yaml:"timeout_ms" json:"timeout_ms"`
	UnhealthyThreshold int `yaml:"unhealthy_threshold" json:"unhealthy_threshold"`
	HealthyThreshold   int `yaml:"healthy_threshold" json:"healthy_threshold"`
}

// Gateway is the load balancer.
type Gateway struct {
	ReplicasProvisioned int         `yaml:"replicas_provisioned" json:"replicas_provisioned"`
	ReplicasActive      int         `yaml:"replicas_active" json:"replicas_active"`
	AttemptTimeoutMs    int         `yaml:"attempt_timeout_ms" json:"attempt_timeout_ms"`
	MaxAttempts         int         `yaml:"max_attempts" json:"max_attempts"`
	PanicThreshold      float64     `yaml:"panic_threshold" json:"panic_threshold"`
	HealthCheck         HealthCheck `yaml:"health_check" json:"health_check"`
}

// App is one application replica.
type App struct {
	Workers        int     `yaml:"workers" json:"workers"`
	WorkMs         float64 `yaml:"work_ms" json:"work_ms"`
	WorkDist       string  `yaml:"work_dist" json:"work_dist"`
	QueueLimit     int     `yaml:"queue_limit" json:"queue_limit"`
	CacheTimeoutMs int     `yaml:"cache_timeout_ms" json:"cache_timeout_ms"`
	DBTimeoutMs    int     `yaml:"db_timeout_ms" json:"db_timeout_ms"`
	HealthInQueue  bool    `yaml:"health_in_queue" json:"health_in_queue"`
}

// Cache is the LRU cache.
type Cache struct {
	Capacity int `yaml:"capacity" json:"capacity"`
	TTLMs    int `yaml:"ttl_ms" json:"ttl_ms"`
}

// DB is the capacity-limited database.
type DB struct {
	Slots       int     `yaml:"slots" json:"slots"`
	ServiceMs   float64 `yaml:"service_ms" json:"service_ms"`
	ServiceDist string  `yaml:"service_dist" json:"service_dist"`
	QueueLimit  int     `yaml:"queue_limit" json:"queue_limit"`
}

// Mitigations are the on/off switches studied in the lab.
type Mitigations struct {
	DeadlinePropagation bool `yaml:"deadline_propagation" json:"deadline_propagation"`
	BackoffJitter       bool `yaml:"backoff_jitter" json:"backoff_jitter"`
	RetryBudget         bool `yaml:"retry_budget" json:"retry_budget"`
	LoadShedding        bool `yaml:"load_shedding" json:"load_shedding"`
	CircuitBreaker      bool `yaml:"circuit_breaker" json:"circuit_breaker"`
	SingleFlight        bool `yaml:"single_flight" json:"single_flight"`
}

// Policies holds the tuning parameters of each mitigation.
type Policies struct {
	Backoff        BackoffPolicy        `yaml:"backoff" json:"backoff"`
	RetryBudget    RetryBudgetPolicy    `yaml:"retry_budget" json:"retry_budget"`
	LoadShedding   LoadSheddingPolicy   `yaml:"load_shedding" json:"load_shedding"`
	CircuitBreaker CircuitBreakerPolicy `yaml:"circuit_breaker" json:"circuit_breaker"`
	Deadline       DeadlinePolicy       `yaml:"deadline" json:"deadline"`
}

// BackoffPolicy parameterises exponential backoff with full jitter.
type BackoffPolicy struct {
	BaseMs int `yaml:"base_ms" json:"base_ms"`
	CapMs  int `yaml:"cap_ms" json:"cap_ms"`
}

// RetryBudgetPolicy parameterises the retry token bucket.
type RetryBudgetPolicy struct {
	Ratio float64 `yaml:"ratio" json:"ratio"`
	Burst float64 `yaml:"burst" json:"burst"`
}

// LoadSheddingPolicy parameterises admission control at app and DB.
type LoadSheddingPolicy struct {
	AppQueueLimit   int  `yaml:"app_queue_limit" json:"app_queue_limit"`
	DBQueueLimit    int  `yaml:"db_queue_limit" json:"db_queue_limit"`
	CoDelTargetMs   int  `yaml:"codel_target_ms" json:"codel_target_ms"`
	CoDelIntervalMs int  `yaml:"codel_interval_ms" json:"codel_interval_ms"`
	AdaptiveLIFO    bool `yaml:"adaptive_lifo" json:"adaptive_lifo"`
}

// CircuitBreakerPolicy parameterises the circuit breaker state machine.
type CircuitBreakerPolicy struct {
	WindowMs       int     `yaml:"window_ms" json:"window_ms"`
	MinRequests    int     `yaml:"min_requests" json:"min_requests"`
	FailureRatio   float64 `yaml:"failure_ratio" json:"failure_ratio"`
	OpenMs         int     `yaml:"open_ms" json:"open_ms"`
	HalfOpenProbes int     `yaml:"half_open_probes" json:"half_open_probes"`
}

// DeadlinePolicy parameterises deadline propagation.
type DeadlinePolicy struct {
	MinBudgetMs int `yaml:"min_budget_ms" json:"min_budget_ms"`
}

// Ms converts an integer millisecond setting to a time.Duration.
func Ms(v int) time.Duration { return time.Duration(v) * time.Millisecond }

// MsF converts a fractional millisecond setting to a time.Duration.
func MsF(v float64) time.Duration { return time.Duration(v * float64(time.Millisecond)) }

// LoadFile reads a YAML config file. Unknown keys are an error so that a
// typo in an experiment file fails loudly instead of silently doing nothing.
func LoadFile(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %q: %w", path, err)
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	var c Config
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("parse config %q: %w", path, err)
	}
	if err := c.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config %q: %w", path, err)
	}
	return &c, nil
}

// DecodeJSON parses a config pushed at runtime via POST /admin/config.
func DecodeJSON(raw []byte) (*Config, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var c Config
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("parse config JSON: %w", err)
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return &c, nil
}

// Validate checks the invariants the services rely on.
func (c *Config) Validate() error {
	var errs []error
	check := func(ok bool, msg string) {
		if !ok {
			errs = append(errs, errors.New(msg))
		}
	}
	check(c.Keys.HotKeys > 0, "keys.hot_keys must be > 0")
	check(c.Keys.ColdFraction >= 0 && c.Keys.ColdFraction <= 1, "keys.cold_fraction must be in [0,1]")
	check(c.Client.DeadlineMs > 0, "client.deadline_ms must be > 0")
	check(c.Client.AttemptTimeoutMs > 0, "client.attempt_timeout_ms must be > 0")
	check(c.Client.MaxAttempts >= 1, "client.max_attempts must be >= 1")
	check(c.Gateway.ReplicasActive >= 1, "gateway.replicas_active must be >= 1")
	check(c.Gateway.ReplicasActive <= c.Gateway.ReplicasProvisioned,
		"gateway.replicas_active must be <= gateway.replicas_provisioned")
	check(c.Gateway.MaxAttempts >= 1, "gateway.max_attempts must be >= 1")
	check(c.Gateway.AttemptTimeoutMs > 0, "gateway.attempt_timeout_ms must be > 0")
	check(c.Gateway.PanicThreshold >= 0 && c.Gateway.PanicThreshold <= 1, "gateway.panic_threshold must be in [0,1]")
	check(c.Gateway.HealthCheck.IntervalMs > 0, "gateway.health_check.interval_ms must be > 0")
	check(c.App.Workers >= 1, "app.workers must be >= 1")
	check(c.App.WorkMs >= 0, "app.work_ms must be >= 0")
	check(c.DB.Slots >= 1, "db.slots must be >= 1")
	check(c.DB.ServiceMs > 0, "db.service_ms must be > 0")
	check(c.Cache.Capacity > 0, "cache.capacity must be > 0")
	check(c.Policies.RetryBudget.Ratio >= 0, "policies.retry_budget.ratio must be >= 0")
	check(c.Policies.CircuitBreaker.FailureRatio > 0 && c.Policies.CircuitBreaker.FailureRatio <= 1,
		"policies.circuit_breaker.failure_ratio must be in (0,1]")
	check(c.Policies.CircuitBreaker.HalfOpenProbes >= 1, "policies.circuit_breaker.half_open_probes must be >= 1")
	return errors.Join(errs...)
}

// Holder stores the current config and lets readers see updates without
// locks (atomic pointer swap). Readers call Get() once per request so a
// request sees one consistent snapshot even if the config changes mid-flight.
type Holder struct {
	p atomic.Pointer[Config]
}

// NewHolder returns a holder initialised with c.
func NewHolder(c *Config) *Holder {
	h := &Holder{}
	h.p.Store(c)
	return h
}

// Get returns the current config snapshot. Never mutate the result.
func (h *Holder) Get() *Config { return h.p.Load() }

// Set atomically replaces the config.
func (h *Holder) Set(c *Config) { h.p.Store(c) }
