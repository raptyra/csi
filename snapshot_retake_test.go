package main

// docs/948 — a snapshot under one of this driver's names that an earlier attempt took, and whose answer was lost, is
// deleted and taken again. The frontend refuses a second create of the name for good, since nothing records whether the
// first completed (docs/311, docs/636): CreateSnapshot failed on every retry, its VolumeSnapshot never became ready, and
// the snapshot went on capturing.

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// earlierAttempt puts on the fake frontend a snapshot an earlier attempt took, whose answer was lost.
func earlierAttempt(f *fakeRaptyra, volumeID, name string) RaptyraSnapshot {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := RaptyraSnapshot{ID: f.id("snap"), Name: name, VolumeID: volumeID, Size: 1 << 30}
	f.snaps[s.ID] = s
	return s
}

func snapshotRequest(name string) *csi.CreateSnapshotRequest {
	return &csi.CreateSnapshotRequest{SourceVolumeId: "vol-1", Name: name}
}

// The retry of a snapshot whose answer was lost reports a snapshot taken again, and the earlier one is gone.
func TestASnapshotWhoseAnswerWasLostIsTakenAgain(t *testing.T) {
	f := newFakeRaptyra()
	d := driverFor(t, f)
	earlier := earlierAttempt(f, "vol-1", "csi-snap-1")
	resp, err := d.CreateSnapshot(context.Background(), snapshotRequest("snap-1"))
	if err != nil {
		t.Fatalf("the retry of a snapshot whose answer was lost failed: %v", err)
	}
	left := f.snapshotNamed("vol-1", "csi-snap-1")
	if len(left) != 1 || left[0].ID == earlier.ID {
		t.Fatalf("the earlier attempt's snapshot %s was kept: the name holds %v", earlier.ID, left)
	}
	if resp.Snapshot.SnapshotId != left[0].ID || resp.Snapshot.SourceVolumeId != "vol-1" || !resp.Snapshot.ReadyToUse {
		t.Fatalf("the response is not the snapshot taken again (%s): %v", left[0].ID, resp.Snapshot)
	}
}

// An earlier attempt's snapshot that cannot be deleted is not reported, and no second one is taken.
func TestAnEarlierSnapshotThatCannotBeDeletedIsNotReported(t *testing.T) {
	f := newFakeRaptyra()
	d := driverFor(t, f)
	earlier := earlierAttempt(f, "vol-1", "csi-snap-2")
	f.mu.Lock()
	f.from["vol-9"] = earlier.ID // a clone copies from it: the frontend refuses its delete (docs/570)
	f.mu.Unlock()
	_, err := d.CreateSnapshot(context.Background(), snapshotRequest("snap-2"))
	if status.Code(err) != codes.Internal {
		t.Fatalf("a snapshot whose earlier copy could not be deleted was answered: %v", err)
	}
	if left := f.snapshotNamed("vol-1", "csi-snap-2"); len(left) != 1 || left[0].ID != earlier.ID {
		t.Fatalf("the earlier snapshot was not kept alone: %v", left)
	}
}

// A create refused for its own reason is answered with it, and deletes nothing.
func TestASnapshotCreateRefusedForItsOwnReasonDeletesNothing(t *testing.T) {
	f := newFakeRaptyra()
	d := driverFor(t, f)
	other := earlierAttempt(f, "vol-1", "csi-snap-other")
	f.mu.Lock()
	f.createRefusal = "Snapshot limit per volume reached"
	f.mu.Unlock()
	_, err := d.CreateSnapshot(context.Background(), snapshotRequest("snap-3"))
	if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "Snapshot limit per volume reached") {
		t.Fatalf("a refused create was not answered with its refusal: %v", err)
	}
	if left := f.snapshotNamed("vol-1", "csi-snap-other"); len(left) != 1 || left[0].ID != other.ID {
		t.Fatalf("another snapshot of the volume was touched: %v", left)
	}
}

// docs/574's retry, after an attempt cut off once it took the temp snapshot and before it started a clone: nothing
// reads that snapshot, whose create's answer may have been lost, so it is deleted and the clone copies from one taken
// again.
func TestAPVCCloneRetryTakesAgainATempSnapshotNoCloneReads(t *testing.T) {
	f := newFakeRaptyra()
	d := driverFor(t, f)
	earlier := earlierAttempt(f, "src-vol", "csi-clone-tmp-pvc-d")
	from := make(chan string, 1)
	go func() {
		for f.onlyCopying() == "" {
			time.Sleep(time.Millisecond)
		}
		clone, source := f.copyingFrom()
		from <- source
		f.publish(clone)
	}()
	clonePollAttempts = 1000
	resp, err := d.CreateVolume(context.Background(), cloneOfPVC("pvc-d"))
	if err != nil {
		t.Fatalf("the retry failed: %v", err)
	}
	if source := <-from; source == "" || source == earlier.ID {
		t.Fatalf("the clone copied from the earlier attempt's snapshot %s (%q)", earlier.ID, source)
	}
	if resp.Volume.ContentSource.GetVolume().GetVolumeId() != "src-vol" {
		t.Fatalf("the response does not name its source: %v", resp.Volume.ContentSource)
	}
	if left := f.snapshotNamed("src-vol", "csi-clone-tmp-pvc-d"); len(left) != 0 {
		t.Fatalf("a temp snapshot was left: %v", left)
	}
}
