package storage

import (
	"bytes"
	"encoding/json"
	"os"
	"reflect"
	"testing"

	"github.com/BrewingCoder/holdfast/src/backend/env"
	"github.com/BrewingCoder/holdfast/src/backend/model"
	privateModel "github.com/BrewingCoder/holdfast/src/backend/private-graph/graph/model"
	"github.com/andybalholm/brotli"
	"github.com/redis/go-redis/v9"
)

func TestFilesystemCompressedEventRoundTrip(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	client := &FilesystemClient{fsRoot: t.TempDir()}
	const projectID, sessionID = 21, 752
	raw := []byte(`[{"type":"sample","label":"écho"},{"count":2}]`)
	var compressed bytes.Buffer
	writer := brotli.NewWriter(&compressed)
	if _, err := writer.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	input, err := os.CreateTemp(t.TempDir(), "session-*.br")
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()
	if _, err = input.Write(compressed.Bytes()); err != nil {
		t.Fatal(err)
	}
	// Upload must read from the beginning even though the writer is at EOF.
	size, err := client.PushCompressedFile(ctx, sessionID, projectID, input,
		SessionContentsCompressed, privateModel.RetentionPeriodSevenDays)
	if err != nil {
		t.Fatal(err)
	}
	if size == nil {
		t.Fatal("stored size is missing")
	}
	if *size != int64(compressed.Len()) {
		t.Fatalf("stored size = %d, want %d bytes", *size, compressed.Len())
	}

	var want []interface{}
	if err := json.Unmarshal(raw, &want); err != nil {
		t.Fatal(err)
	}
	got, err := client.ReadSessionEvents(ctx, sessionID, projectID)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %#v, want %#v", got, want)
	}
}

func TestFilesystemRawEventsAccumulateAndFilter(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	client := &FilesystemClient{fsRoot: t.TempDir()}
	const projectID, sessionID = 21, 753

	for _, batch := range [][]redis.Z{
		{{Score: 11, Member: "first"}, {Score: 11.25, Member: "beacon"}},
		{{Score: 15, Member: "second"}},
	} {
		if err := client.PushRawEvents(ctx, sessionID, projectID, model.PayloadTypeEvents, batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.PushRawEvents(ctx, sessionID, projectID, model.PayloadTypeResources,
		[]redis.Z{{Score: 99, Member: "resource"}}); err != nil {
		t.Fatal(err)
	}

	got, err := client.GetRawData(ctx, sessionID, projectID, model.PayloadTypeEvents)
	if err != nil {
		t.Fatal(err)
	}
	want := map[int64]string{11: "first", 15: "second"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %#v, want %#v", got, want)
	}
}

func TestSessionBucketKeyVersionBoundary(t *testing.T) {
	t.Parallel()
	prefix := ""
	if env.IsDevEnv() {
		prefix = "dev/"
	}
	for _, tc := range []struct {
		id   int
		want string
	}{
		{149999999, prefix + "21/149999999/session-contents-compressed"},
		{150000000, "v2/" + prefix + "21/150000000/session-contents-compressed"},
		{150000001, "v2/" + prefix + "21/150000001/session-contents-compressed"},
	} {
		got := bucketKey(tc.id, 21, SessionContentsCompressed)
		if got == nil {
			t.Fatalf("session %d: missing bucket key", tc.id)
		}
		if *got != tc.want {
			t.Errorf("session %d: got %q, want %q", tc.id, *got, tc.want)
		}
	}
}
