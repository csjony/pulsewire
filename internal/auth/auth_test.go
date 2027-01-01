package auth

import (
	"context"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"
)

func TestParseKeysAndLookup(t *testing.T) {
	keys, err := ParseKeys("acme=" + HashKey("secret-a") + ", globex=" + HashKey("secret-g"))
	if err != nil {
		t.Fatal(err)
	}
	if tenant, ok := keys.Tenant("secret-g"); !ok || tenant != "globex" {
		t.Fatalf("got %q %v", tenant, ok)
	}
	if _, ok := keys.Tenant("nope"); ok {
		t.Fatal("unknown key accepted")
	}
}

func TestParseKeysErrors(t *testing.T) {
	for _, spec := range []string{"", "acme", "acme=zz", "acme=abcd", "=" + HashKey("a"), "acme=" + HashKey("same") + ",globex=" + HashKey("same")} {
		if _, err := ParseKeys(spec); err == nil {
			t.Errorf("%q: want error", spec)
		}
	}
}

func TestATenantCanHaveTwoKeysWhileOneIsReplaced(t *testing.T) {
	keys, err := ParseKeys("acme=" + HashKey("old") + ",acme=" + HashKey("new"))
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{"old", "new"} {
		if tenant, ok := keys.Tenant(raw); !ok || tenant != "acme" {
			t.Errorf("%s: got %q %v", raw, tenant, ok)
		}
	}
}

func TestStrangersAreTurnedAwayBeforeTheirMessageIsRead(t *testing.T) {
	keys, _ := ParseKeys("acme=" + HashKey("secret-a"))
	call := func(method string, md metadata.MD) error {
		_, err := keys.TapHandle(context.Background(), &tap.Info{FullMethodName: method, Header: md})
		return err
	}
	const publish = "/pulsewire.v1.IngestService/Publish"
	if err := call(publish, nil); status.Code(err) != codes.Unauthenticated {
		t.Errorf("no key: %v", err)
	}
	if err := call(publish, metadata.Pairs(Header, "secret-a")); err != nil {
		t.Errorf("good key: %v", err)
	}
	if err := call("/grpc.health.v1.Health/Check", nil); err != nil {
		t.Errorf("health check: %v", err)
	}
}

func TestInterceptor(t *testing.T) {
	keys, _ := ParseKeys("acme=" + HashKey("secret-a"))
	ic := keys.UnaryInterceptor()
	info := &grpc.UnaryServerInfo{FullMethod: "/pulsewire.v1.IngestService/Publish"}
	handler := func(ctx context.Context, _ any) (any, error) {
		tenant, _ := TenantFrom(ctx)
		return tenant, nil
	}

	if _, err := ic(context.Background(), nil, info, handler); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("no key: %v", err)
	}
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(Header, "wrong"))
	if _, err := ic(ctx, nil, info, handler); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("wrong key: %v", err)
	}
	ctx = metadata.NewIncomingContext(context.Background(), metadata.Pairs(Header, "secret-a"))
	got, err := ic(ctx, nil, info, handler)
	if err != nil || got != "acme" {
		t.Fatalf("good key: %v %v", got, err)
	}
	health := &grpc.UnaryServerInfo{FullMethod: "/grpc.health.v1.Health/Check"}
	if _, err := ic(context.Background(), nil, health, handler); err != nil {
		t.Fatalf("health check blocked: %v", err)
	}
}
