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
)

// Header carries the API key on every gRPC call.
const Header = "x-api-key"

type tenantKey struct{}

// Keys holds tenant -> sha256(key).
type Keys struct {
	hashes map[string][32]byte
}

// ParseKeys reads "tenant=hexsha256,tenant2=hexsha256".
func ParseKeys(spec string) (*Keys, error) {
	k := &Keys{hashes: map[string][32]byte{}}
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		tenant, hexHash, ok := strings.Cut(part, "=")
		if !ok {
			return nil, fmt.Errorf("api key entry %q: want tenant=sha256hex", part)
		}
		raw, err := hex.DecodeString(hexHash)
		if err != nil || len(raw) != sha256.Size {
			return nil, fmt.Errorf("api key entry for %q: not a sha256 hex digest", tenant)
		}
		k.hashes[tenant] = [32]byte(raw)
	}
	if len(k.hashes) == 0 {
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
	for tenant, h := range k.hashes {
		if subtle.ConstantTimeCompare(sum[:], h[:]) == 1 {
			found = tenant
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
