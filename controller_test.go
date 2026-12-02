package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fakeRaptyra answers the Admin REST calls a PVC-from-PVC clone makes, as the frontend does: a
// clone's volume is not found until its copy is published, a second snapshot of one name on a
// volume is refused, a clone's name is held while it copies, and a snapshot a clone still copies
// from is not deleted (docs/570).
type fakeRaptyra struct {
	mu        sync.Mutex
	next      int
	snaps     map[string]RaptyraSnapshot
	published map[string]RaptyraVolume
	copying   map[string]RaptyraVolume // clone id -> the clone, while it copies
	from      map[string]string        // clone id -> the snapshot it copies from
	refused   []string                 // deletes refused while a clone copied from the snapshot
	// docs/948 — when set, every snapshot create is refused with it.
	createRefusal string
}

// copyingFrom returns the only clone copying and the snapshot it copies from (docs/948).
func (f *fakeRaptyra) copyingFrom() (clone, snapshot string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for id := range f.copying {
		return id, f.from[id]
	}
	return "", ""
}

func newFakeRaptyra() *fakeRaptyra {
	return &fakeRaptyra{snaps: map[string]RaptyraSnapshot{}, published: map[string]RaptyraVolume{},
		copying: map[string]RaptyraVolume{}, from: map[string]string{}}
}

func (f *fakeRaptyra) id(kind string) string {
	f.next++
	return fmt.Sprintf("%s-%d", kind, f.next)
}

// publish ends a clone's copy: its volume is found from now on.
func (f *fakeRaptyra) publish(cloneID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.published[cloneID] = f.copying[cloneID]
	delete(f.copying, cloneID)
	delete(f.from, cloneID)
}

// fail ends a clone's copy refused: no volume, its name released.
func (f *fakeRaptyra) fail(cloneID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.copying, cloneID)
	delete(f.from, cloneID)
}

func (f *fakeRaptyra) snapshotNamed(volumeID, name string) []RaptyraSnapshot {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []RaptyraSnapshot
	for _, s := range f.snaps {
		if s.VolumeID == volumeID && s.Name == name {
			out = append(out, s)
		}
	}
	return out
}

func (f *fakeRaptyra) onlyCopying() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	for id := range f.copying {
		return id
	}
	return ""
}

func (f *fakeRaptyra) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	reply := func(code int, v interface{}) {
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}
	var body map[string]string
	_ = json.NewDecoder(r.Body).Decode(&body)
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/api/v1/"), "/")
	switch {
	case r.Method == "POST" && r.URL.Path == "/api/v1/auth/login":
		reply(200, map[string]string{"token": "t"})
	case r.Method == "POST" && len(parts) == 3 && parts[0] == "volumes" && parts[2] == "snapshots":
		if f.createRefusal != "" {
			reply(500, map[string]string{"error": f.createRefusal})
			return
		}
		for _, s := range f.snaps {
			if s.VolumeID == parts[1] && s.Name == body["name"] {
				reply(400, map[string]string{"error": "snapshot " + s.ID + " already exists"})
				return
			}
		}
		s := RaptyraSnapshot{ID: f.id("snap"), Name: body["name"], VolumeID: parts[1], Size: 1 << 30, CreatedAt: 1796138857}
		f.snaps[s.ID] = s
		reply(200, s)
	case r.Method == "POST" && len(parts) == 3 && parts[0] == "snapshots" && parts[2] == "clone":
		for _, v := range f.copying {
			if v.Name == body["name"] {
				reply(400, map[string]string{"error": "the name " + v.Name + " is held by a clone still copying"})
				return
			}
		}
		v := RaptyraVolume{ID: f.id("vol"), Name: body["name"], Size: 1 << 30}
		f.copying[v.ID] = v
		f.from[v.ID] = parts[1]
		reply(200, v)
	case r.Method == "GET" && len(parts) == 2 && parts[0] == "volumes":
		for _, v := range f.published {
			if v.ID == parts[1] || v.Name == parts[1] {
				reply(200, v)
				return
			}
		}
		reply(404, map[string]string{"error": "Volume not found"})
	case r.Method == "GET" && r.URL.Path == "/api/v1/snapshots":
		out := []RaptyraSnapshot{}
		for _, s := range f.snaps {
			if s.VolumeID == r.URL.Query().Get("volume_id") {
				out = append(out, s)
			}
		}
		reply(200, out)
	case r.Method == "DELETE" && len(parts) == 2 && parts[0] == "snapshots":
		for clone, snap := range f.from {
			if snap == parts[1] {
				f.refused = append(f.refused, parts[1])
				reply(400, map[string]string{"error": "a clone still copying from it: " + clone})
				return
			}
		}
		if _, ok := f.snaps[parts[1]]; !ok {
			reply(404, map[string]string{"error": "Snapshot not found"})
			return
		}
		delete(f.snaps, parts[1])
		reply(200, map[string]string{})
	default:
		reply(404, map[string]string{"error": "no such route " + r.Method + " " + r.URL.String()})
	}
}

// cloneOfPVC is the CreateVolume request of a PVC cloned from PVC (CSI volume) "src-vol".
func cloneOfPVC(name string) *csi.CreateVolumeRequest {
	return &csi.CreateVolumeRequest{
		Name: name,
		VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{
			Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: "src-vol"}}},
	}
}

// plainClient is a client of a test's plain-HTTP admin API.
func plainClient(t *testing.T, url string) *RaptyraClient {
	c, err := NewRaptyraClient(url, "u", "p", "")
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func driverFor(t *testing.T, f *fakeRaptyra) *Driver {
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	attempts, interval := clonePollAttempts, clonePollInterval
	clonePollAttempts, clonePollInterval = 3, time.Millisecond
	t.Cleanup(func() { clonePollAttempts, clonePollInterval = attempts, interval })
	return &Driver{client: plainClient(t, srv.URL), targetIP: "10.0.0.1"}
}

// A clone published within the wait: its throwaway snapshot is deleted then, and the response
// names its source.
func TestAPVCCloneDeletesItsTempSnapshotOnceItIsPublished(t *testing.T) {
	f := newFakeRaptyra()
	d := driverFor(t, f)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for f.onlyCopying() == "" {
			time.Sleep(time.Millisecond)
		}
		f.publish(f.onlyCopying())
	}()
	clonePollAttempts = 1000
	resp, err := d.CreateVolume(context.Background(), cloneOfPVC("pvc-a"))
	<-done
	if err != nil {
		t.Fatalf("the clone failed: %v", err)
	}
	if resp.Volume.ContentSource.GetVolume().GetVolumeId() != "src-vol" {
		t.Fatalf("the response does not name its source: %v", resp.Volume.ContentSource)
	}
	if left := f.snapshotNamed("src-vol", "csi-clone-tmp-pvc-a"); len(left) != 0 {
		t.Fatalf("the temp snapshot was left: %v", left)
	}
}

// docs/574 — a clone still copying when the wait runs out: its snapshot is kept for the copy, a
// retry meanwhile reuses it and starts nothing, and the retry that finds the clone published
// deletes it and names the source. The old code tried the delete at once (refused, docs/570),
// failed every retry on the snapshot's name, and once the clone was published returned it with
// no source and never deleted the snapshot.
func TestAPVCCloneSlowerThanTheWaitDeletesItsTempSnapshotOnceTheRetryFindsItPublished(t *testing.T) {
	f := newFakeRaptyra()
	d := driverFor(t, f)
	_, err := d.CreateVolume(context.Background(), cloneOfPVC("pvc-b"))
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("a clone still copying after the wait: %v", err)
	}
	clone := f.onlyCopying()
	if clone == "" || len(f.snapshotNamed("src-vol", "csi-clone-tmp-pvc-b")) != 1 {
		t.Fatalf("the copy or its snapshot is gone: clone %q", clone)
	}
	// Asked again while it copies: refused, and its snapshot kept.
	if _, err := d.CreateVolume(context.Background(), cloneOfPVC("pvc-b")); err == nil {
		t.Fatal("a retry while the clone copies succeeded")
	}
	if f.onlyCopying() != clone || len(f.snapshotNamed("src-vol", "csi-clone-tmp-pvc-b")) != 1 {
		t.Fatal("a retry while the clone copied started another or removed its snapshot")
	}
	f.publish(clone)
	resp, err := d.CreateVolume(context.Background(), cloneOfPVC("pvc-b"))
	if err != nil {
		t.Fatalf("the retry after the clone was published failed: %v", err)
	}
	if resp.Volume.VolumeId != clone || resp.Volume.ContentSource.GetVolume().GetVolumeId() != "src-vol" {
		t.Fatalf("the retry's response is not the clone made from its source: %v", resp.Volume)
	}
	if left := f.snapshotNamed("src-vol", "csi-clone-tmp-pvc-b"); len(left) != 0 {
		t.Fatalf("the temp snapshot of a published clone was left behind: %v", left)
	}
}

// docs/574 — a clone refused after the wait ran out (its copy failed): the retry clones again,
// where the old code failed on the snapshot's name for good. docs/948 — from a temp snapshot
// taken again: once its copy failed nothing reads the first attempt's, which is deleted and taken
// again, as one whose create's answer was lost must be.
func TestAPVCCloneWhoseCopyFailedIsClonedAgainFromATempSnapshotTakenAgain(t *testing.T) {
	f := newFakeRaptyra()
	d := driverFor(t, f)
	if _, err := d.CreateVolume(context.Background(), cloneOfPVC("pvc-c")); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("first attempt: %v", err)
	}
	f.fail(f.onlyCopying())
	snap := f.snapshotNamed("src-vol", "csi-clone-tmp-pvc-c")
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
	resp, err := d.CreateVolume(context.Background(), cloneOfPVC("pvc-c"))
	if err != nil {
		t.Fatalf("the retry after a failed copy did not clone again: %v", err)
	}
	if len(snap) != 1 || resp.Volume.ContentSource.GetVolume().GetVolumeId() != "src-vol" {
		t.Fatalf("snapshot %v, response %v", snap, resp.Volume)
	}
	if source := <-from; source == "" || source == snap[0].ID {
		t.Fatalf("the retry cloned from the first attempt's snapshot %s (%q)", snap[0].ID, source)
	}
	if left := f.snapshotNamed("src-vol", "csi-clone-tmp-pvc-c"); len(left) != 0 {
		t.Fatalf("the temp snapshot was left: %v", left)
	}
}

// docs/635 — ControllerUnpublishVolume answers only once the frontend confirms the revoke: an unconfirmed one fails it
// (the CO retries), a volume that no longer exists counts as unpublished, and with no node ID every host is revoked
// (close-acl). It used to log a failed deny and answer success, and to revoke nothing for a request with no node.
func TestUnpublishAnswersOnlyAnEnforcedRevoke(t *testing.T) {
	var mu sync.Mutex
	answer := http.StatusServiceUnavailable
	var asked []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/auth/login" {
			_ = json.NewEncoder(w).Encode(map[string]string{"token": "t"})
			return
		}
		mu.Lock()
		asked = append(asked, r.Method+" "+r.URL.Path)
		code := answer
		mu.Unlock()
		w.WriteHeader(code)
		_, _ = fmt.Fprintf(w, `{"error":"answered %d"}`, code)
	}))
	t.Cleanup(srv.Close)
	d := &Driver{client: plainClient(t, srv.URL)}
	unpublish := func(volume, node string, code int) error {
		mu.Lock()
		answer = code
		mu.Unlock()
		_, err := d.ControllerUnpublishVolume(context.Background(),
			&csi.ControllerUnpublishVolumeRequest{VolumeId: volume, NodeId: node})
		return err
	}
	for _, c := range []struct {
		code int
		want codes.Code
	}{{http.StatusServiceUnavailable, codes.Unavailable}, {http.StatusConflict, codes.FailedPrecondition},
		{http.StatusInternalServerError, codes.Internal}, {http.StatusOK, codes.OK}, {http.StatusNotFound, codes.OK}} {
		if got := status.Code(unpublish("v1", "nqn.node-a", c.code)); got != c.want {
			t.Fatalf("a deny answered %d: unpublish returned %v, want %v", c.code, got, c.want)
		}
	}
	if got := status.Code(unpublish("v1", "", http.StatusServiceUnavailable)); got != codes.Unavailable {
		t.Fatalf("an unconfirmed close: unpublish returned %v", got)
	}
	if err := unpublish("v1", "", http.StatusOK); err != nil {
		t.Fatalf("a confirmed close: %v", err)
	}
	if got := status.Code(unpublish("", "nqn.node-a", http.StatusOK)); got != codes.InvalidArgument {
		t.Fatalf("no volume ID: unpublish returned %v", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if asked[0] != "POST /api/v1/volumes/v1/acl/deny" || asked[len(asked)-1] != "POST /api/v1/volumes/v1/acl/close" {
		t.Fatalf("a node's unpublish must deny it and one with no node close the ACL: %v", asked)
	}
}

func TestCreateSnapshotPopulatesCreationTime(t *testing.T) {
	f := newFakeRaptyra()
	d := driverFor(t, f)
	resp, err := d.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{
		SourceVolumeId: "vol-1",
		Name:           "snap-time",
	})
	if err != nil {
		t.Fatalf("CreateSnapshot failed: %v", err)
	}
	if resp.Snapshot.GetCreationTime() == nil || resp.Snapshot.GetCreationTime().AsTime().Unix() != 1796138857 {
		t.Fatalf("CreationTime = %v, want unix 1796138857", resp.Snapshot.GetCreationTime())
	}
}

func TestCreateVolumeFromSnapshotWaitsUntilPublished(t *testing.T) {
	f := newFakeRaptyra()
	d := driverFor(t, f)
	f.mu.Lock()
	f.snaps["snap-src"] = RaptyraSnapshot{ID: "snap-src", Name: "s1", VolumeID: "vol-src", Size: 1 << 30, CreatedAt: 1796138857}
	f.mu.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		for f.onlyCopying() == "" {
			time.Sleep(time.Millisecond)
		}
		f.publish(f.onlyCopying())
	}()
	clonePollAttempts = 1000
	resp, err := d.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name: "pvc-snap-clone",
		VolumeContentSource: &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: "snap-src"},
			},
		},
	})
	<-done
	if err != nil {
		t.Fatalf("CreateVolume from snapshot failed: %v", err)
	}
	if got, _ := d.client.GetVolume(resp.Volume.VolumeId); got == nil {
		t.Fatalf("CreateVolume returned before clone %s was published", resp.Volume.VolumeId)
	}
}

func TestCreateVolumeRejectsInvalidReplicas(t *testing.T) {
	f := newFakeRaptyra()
	d := driverFor(t, f)
	for _, bad := range []string{"abc", "0", "-1"} {
		_, err := d.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
			Name:       "pvc-bad-rep",
			Parameters: map[string]string{"replicas": bad},
		})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("replicas=%q returned %v, want InvalidArgument", bad, err)
		}
	}
}
