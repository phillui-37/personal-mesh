package assistant

import (
	"context"

	"github.com/phillui-37/personal-mesh/internal/dreaming"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type domainContextKey struct{}

// WithDomain binds a server-selected data domain independently of scheduling.
// A nested call cannot elevate an Ops context to personal access.
func WithDomain(ctx context.Context, domain contracts.Domain) context.Context {
	if DomainFromContext(ctx) == contracts.DomainOps || domain != contracts.DomainPersonal {
		domain = contracts.DomainOps
	}
	return context.WithValue(ctx, domainContextKey{}, domain)
}

// DomainFromContext returns the bound domain or the zero value for legacy callers.
func DomainFromContext(ctx context.Context) contracts.Domain {
	domain, _ := ctx.Value(domainContextKey{}).(contracts.Domain)
	return domain
}

func memoryScopeAllowed(ctx context.Context, scope string) bool {
	return DomainFromContext(ctx) != contracts.DomainOps ||
		(!IsForbiddenA2AMemoryScope(scope) && !dreaming.IsWorkingMemoryScope(scope))
}
