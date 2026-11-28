package msgq

import (
	"slices"
	"testing"

	"github.com/ngnl47/tx/server"
)

func TestRegistrationDeclaresMsgQDependencies(t *testing.T) {
	service, err := NewConfigured(func() (Options, error) {
		return Options{}, nil
	})
	if err != nil {
		t.Fatalf("NewConfigured returned error: %v", err)
	}
	registration := service.Registration("project-mailbox")
	want := []server.CModID{server.CModRPC, server.CModRedisStorage, server.CModDiscovery}
	if registration.Spec.Name != "project-mailbox" || !slices.Equal(registration.Spec.Requires, want) {
		t.Fatalf("registration spec = %#v", registration.Spec)
	}
}
