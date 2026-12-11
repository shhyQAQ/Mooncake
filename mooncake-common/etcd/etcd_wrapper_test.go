package main

import (
	"bytes"
	"context"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

func TestMarshalStoreRangePreservesBinaryBytes(t *testing.T) {
	value := make([]byte, 256)
	for i := range value {
		value[i] = byte(i)
	}
	resp := &clientv3.GetResponse{Kvs: []*mvccpb.KeyValue{
		{Key: []byte{0, 0xff, 0x80}, Value: value},
		{Key: []byte{}, Value: []byte{}},
	}}
	got, err := marshalStoreRange(resp)
	if err != nil {
		t.Fatal(err)
	}
	want := []byte{2, 0, 0, 0, 3, 0, 0, 0, 0, 1, 0, 0, 0, 0xff, 0x80}
	want = append(want, value...)
	want = append(want, make([]byte, 8)...)
	if !bytes.Equal(got, want) {
		t.Fatalf("binary range wire mismatch: got %x, want %x", got, want)
	}
	empty, err := marshalStoreRange(&clientv3.GetResponse{})
	if err != nil || !bytes.Equal(empty, []byte{0, 0, 0, 0}) {
		t.Fatalf("empty range: %x, %v", empty, err)
	}
}

func TestNewMaintenanceSessionCancelsStartup(t *testing.T) {
	original := startMaintenanceSession
	defer func() { startMaintenanceSession = original }()

	started := make(chan struct{})
	startMaintenanceSession = func(ctx context.Context, _ *clientv3.Client,
		_ int) (*concurrency.Session, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}

	result := make(chan error, 1)
	go func() {
		_, err := newMaintenanceSession(nil, 30, 10*time.Millisecond)
		result <- err
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("maintenance session startup was not attempted")
	}
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("expected startup cancellation error")
		}
	case <-time.After(time.Second):
		t.Fatal("maintenance session startup did not cancel")
	}
}
