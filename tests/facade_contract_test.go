package tests

import (
	"github.com/ngnl47/tx/server"
	txstorage "github.com/ngnl47/tx/storage"
	txmongo "github.com/ngnl47/tx/storage/mongo"
	"reflect"
	"testing"
)

func TestStorageCapabilitiesExposeOnlyTheirDeclaredReaders(t *testing.T) {
	assertStorageReaderMethods(t, reflect.TypeOf((*server.Storage)(nil)).Elem())
	assertStorageReaderMethods(t, reflect.TypeOf((*server.RedisStorage)(nil)).Elem(), "RedisReader")
	assertStorageReaderMethods(t, reflect.TypeOf((*server.MongoStorage)(nil)).Elem(), "MongoReader")
	assertStorageReaderMethods(t, reflect.TypeOf((*server.FusionStorage)(nil)).Elem(), "FusionReader")
}

func TestMongoStorageExposesOnlyNarrowAtomicCapabilities(t *testing.T) {
	var capability server.MongoStorage
	var _ txstorage.DocumentBackfiller = capability
	var _ txmongo.CounterStore = capability
}

func TestRunOptionsDoNotExposeManualInstanceID(t *testing.T) {
	if _, ok := reflect.TypeOf(server.RunOptions{}).FieldByName("InstanceID"); ok {
		t.Fatal("运行身份不能由业务手工指定")
	}
}

func assertStorageReaderMethods(t *testing.T, current reflect.Type, allowed ...string) {
	t.Helper()
	want := make(map[string]struct{}, len(allowed))
	for _, name := range allowed {
		want[name] = struct{}{}
	}
	for _, name := range []string{"RedisReader", "MongoReader", "FusionReader"} {
		_, exists := current.MethodByName(name)
		_, expected := want[name]
		if exists != expected {
			t.Fatalf("%s method %s exists = %t, want %t", current, name, exists, expected)
		}
	}
}
