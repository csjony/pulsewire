// Package auth maps API keys to tenants. Only SHA-256 hashes of keys are
// configured, so a leaked config file does not leak usable keys.
package auth

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"
)

// Header carries the API key on every gRPC call.
const Header = "x-api-key"

type tenantKey struct{}

// Keys holds the sha256 of every key and the tenant it belongs to.
type Keys struct {
	entries []entry
}

type entry struct {
	tenant string
	hash   [32]byte
}

// ParseKeys reads "tenant=hexsha256,tenant2=hexsha256". A tenant may be listed
// more than once, so a key can be replaced without a moment when neither works.
func ParseKeys(spec string) (*Keys, error) {
	k := &Keys{}
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		tenant, hexHash, ok := strings.Cut(part, "=")
		if !ok || tenant == "" {
			return nil, fmt.Errorf("api key entry %d: want tenant=sha256hex", len(k.entries)+1)
		}
		raw, err := hex.DecodeString(hexHash)
		if err != nil || len(raw) != sha256.Size {
			return nil, fmt.Errorf("api key entry for %q: not a sha256 hex digest", tenant)
		}
		e := entry{tenant, [32]byte(raw)}
		for _, o := range k.entries {
			if o.hash == e.hash && o.tenant != tenant {
				return nil, fmt.Errorf("tenants %q and %q have the same API key", o.tenant, tenant)
			}
		}
		k.entries = append(k.entries, e)
	}
	if len(k.entries) == 0 {
		return nil, fmt.Errorf("no API keys configured")
	}
	return k, nil
}

// HashKey returns the hex digest to put in configuration for a raw key.
func HashKey(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

// Tenant returns the tenant a raw key belongs to. Every entry is compared in
// constant time so the response time does not reveal which tenant matched.
func (k *Keys) Tenant(raw string) (string, bool) {
	sum := sha256.Sum256([]byte(raw))
	found := ""
	for _, e := range k.entries {
		if subtle.ConstantTimeCompare(sum[:], e.hash[:]) == 1 {
			found = e.tenant
		}
	}
	return found, found != ""
}

// TenantFrom returns the authenticated tenant stored by the interceptor.
func TenantFrom(ctx context.Context) (string, bool) {
	t, ok := ctx.Value(tenantKey{}).(string)
	return t, ok
}

// WithTenant is used by tests and by the interceptor.
func WithTenant(ctx context.Context, tenant string) context.Context {
	return context.WithValue(ctx, tenantKey{}, tenant)
}

// TapHandle turns away calls without a known key before their message is read,
// so a stranger can't make the server take in large bodies. UnaryInterceptor
// still decides; this only saves the work.
func (k *Keys) TapHandle(ctx context.Context, info *tap.Info) (context.Context, error) {
	if !strings.HasPrefix(info.FullMethodName, "/pulsewire.") {
		return ctx, nil // health checks and reflection
	}
	if vals := info.Header.Get(Header); len(vals) == 1 {
		if _, ok := k.Tenant(vals[0]); ok {
			return ctx, nil
		}
	}
	return nil, status.Error(codes.Unauthenticated, "missing or unknown "+Header)
}

// UnaryInterceptor rejects calls without a known key. Health checks and
// reflection stay open so that Kubernetes probes work.
func (k *Keys) UnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if strings.HasPrefix(info.FullMethod, "/grpc.health.v1.Health/") {
			return next(ctx, req)
		}
		md, _ := metadata.FromIncomingContext(ctx)
		vals := md.Get(Header)
		if len(vals) != 1 {
			return nil, status.Error(codes.Unauthenticated, "missing "+Header)
		}
		tenant, ok := k.Tenant(vals[0])
		if !ok {
			return nil, status.Error(codes.Unauthenticated, "unknown API key")
		}
		return next(WithTenant(ctx, tenant), req)
	}
}
