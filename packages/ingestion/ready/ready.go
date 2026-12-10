// Package ready implements a tiny readiness registry for the /ready endpoint.
package ready

import (
	"context"
	"sync"
)

type CheckFunc func(context.Context) error

type Registry struct {
	mu     sync.RWMutex
	ready  bool
	checks map[string]CheckFunc
}

func New() *Registry {
	return &Registry{checks: make(map[string]CheckFunc)}
}

// SetReady flips the service-level readiness switch (set after startup).
func (r *Registry) SetReady(v bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ready = v
}

// AddCheck registers a named dependency probe.
func (r *Registry) AddCheck(name string, check CheckFunc) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.checks[name] = check
}

// Snapshot runs every check and returns overall readiness plus per-check detail.
// Dependencies are only probed once the service-level switch is on.
func (r *Registry) Snapshot(ctx context.Context) (bool, map[string]string) {
	r.mu.RLock()
	ready := r.ready
	checks := make(map[string]CheckFunc, len(r.checks))
	for name, check := range r.checks {
		checks[name] = check
	}
	r.mu.RUnlock()

	details := make(map[string]string, len(checks))
	if !ready {
		details["service"] = "starting"
		return false, details
	}
	ok := true
	for name, check := range checks {
		if err := check(ctx); err != nil {
			ok = false
			details[name] = err.Error()
			continue
		}
		details[name] = "ok"
	}
	return ok, details
}
