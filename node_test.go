package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fakeHost answers for the host's tools as NodeExpandVolume calls them on a mounted ext4 volume:
// findmnt names the filesystem and its device, blockdev reports the device's size (it grows to
// `grown` once the host has looked `rescanAfter` times, as a rescan after the namespace notice
// would), and resize2fs records the size the device had when it ran.
type fakeHost struct {
	mu          sync.Mutex
	size        int64
	grown       int64
	rescanAfter int
	looks       int
	grewAt      []int64
}

func (h *fakeHost) cmd(name string, args ...string) *exec.Cmd {
	h.mu.Lock()
	defer h.mu.Unlock()
	switch {
	case name == "findmnt" && strings.Contains(strings.Join(args, " "), "FSTYPE"):
		return exec.Command("echo", "ext4")
	case name == "findmnt":
		return exec.Command("echo", "/dev/nvme7n1")
	case name == "blockdev":
		h.looks++
		if h.rescanAfter > 0 && h.looks > h.rescanAfter {
			h.size = h.grown
		}
		return exec.Command("echo", fmt.Sprint(h.size))
	case name == "resize2fs":
		h.grewAt = append(h.grewAt, h.size)
		return exec.Command("true")
	}
	return exec.Command("false")
}

func withFakeHost(t *testing.T, h *fakeHost, wait time.Duration) {
	t.Helper()
	cmd, w, p := hostCmd, expandWait, expandPoll
	hostCmd, expandWait, expandPoll = h.cmd, wait, time.Millisecond
	t.Cleanup(func() { hostCmd, expandWait, expandPoll = cmd, w, p })
}

func expand(to int64) *csi.NodeExpandVolumeRequest {
	return &csi.NodeExpandVolumeRequest{
		VolumeId:      "vol-1",
		VolumePath:    "/var/lib/kubelet/pods/p/volumes/v/mount",
		CapacityRange: &csi.CapacityRange{RequiredBytes: to},
	}
}

const gib = int64(1) << 30

// docs/584 — the extend returns once the targets hold the new size, and the host learns it from a
// target's namespace notice and rescans on its own, after that. NodeExpandVolume ran resize2fs at
// once: on a device still at the old size it grew nothing, and the claim reported a capacity its
// filesystem did not have. It now grows the filesystem once the device shows the new size.
func TestNodeExpandGrowsTheFilesystemOnceTheDeviceHasTheNewSize(t *testing.T) {
	h := &fakeHost{size: gib, grown: 2 * gib, rescanAfter: 3}
	withFakeHost(t, h, 5*time.Second)
	if _, err := (&Driver{}).NodeExpandVolume(context.Background(), expand(2*gib)); err != nil {
		t.Fatalf("expand failed: %v", err)
	}
	if len(h.grewAt) != 1 || h.grewAt[0] != 2*gib {
		t.Fatalf("resize2fs ran on a device of %v bytes, want one run at %d: the filesystem was grown before the device had the new size",
			h.grewAt, 2*gib)
	}
}

// docs/584 — a device that never shows the new size fails the expansion Unavailable, so the CO
// retries it, and the filesystem is not grown.
func TestNodeExpandIsUnavailableWhileTheDeviceKeepsTheOldSize(t *testing.T) {
	h := &fakeHost{size: gib}
	withFakeHost(t, h, 30*time.Millisecond)
	_, err := (&Driver{}).NodeExpandVolume(context.Background(), expand(2*gib))
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("expand of a device at the old size answered %v, want Unavailable", err)
	}
	if len(h.grewAt) != 0 {
		t.Fatalf("resize2fs ran on a device at the old size (%v)", h.grewAt)
	}
}

// docs/584 — the size is a whole number of 512-byte sectors: a requested size that is not is met
// by the sectors below it, and a device already at the size is grown at once.
func TestNodeExpandTakesTheDeviceSizeInWholeSectors(t *testing.T) {
	h := &fakeHost{size: 2 * gib}
	withFakeHost(t, h, 30*time.Millisecond)
	if _, err := (&Driver{}).NodeExpandVolume(context.Background(), expand(2*gib+100)); err != nil {
		t.Fatalf("expand failed: %v", err)
	}
	if len(h.grewAt) != 1 || h.looks != 1 {
		t.Fatalf("resize2fs runs %v after %d looks, want one run after one look", h.grewAt, h.looks)
	}
}

func TestSetNVMeRoundRobinAndFindDevice(t *testing.T) {
	tmp := t.TempDir()
	prev := sysfsOverride
	sysfsOverride = tmp
	t.Cleanup(func() { sysfsOverride = prev })

	nguid := "b01068802dbc4898a0e8ad355842832b"
	nqn := "nqn.2024-01.com.raptyra:raptyra." + nguid
	subsysDir := filepath.Join(tmp, "class/nvme-subsystem/nvme-subsys40")
	if err := os.MkdirAll(filepath.Join(subsysDir, "nvme40c40n1"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(subsysDir, "nvme40n1"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(subsysDir, "subsysnqn"), []byte(nqn+"\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(subsysDir, "iopolicy"), []byte("numa\n"), 0644); err != nil {
		t.Fatal(err)
	}

	if err := setNVMeRoundRobin(nqn); err != nil {
		t.Fatalf("setNVMeRoundRobin failed: %v", err)
	}
	gotPolicy, err := os.ReadFile(filepath.Join(subsysDir, "iopolicy"))
	if err != nil || strings.TrimSpace(string(gotPolicy)) != "round-robin" {
		t.Fatalf("iopolicy = %q (err=%v), want round-robin", string(gotPolicy), err)
	}

	dev, err := findNVMeDeviceOnce(nguid)
	if err != nil || dev != "/dev/nvme40n1" {
		t.Fatalf("findNVMeDeviceOnce = (%q, %v), want /dev/nvme40n1", dev, err)
	}
}

func TestNodePublishIsIdempotentWhenAlreadyMounted(t *testing.T) {
	staging := t.TempDir()
	if err := os.WriteFile(filepath.Join(staging, "device"), []byte("/dev/nvme40n1"), 0640); err != nil {
		t.Fatal(err)
	}
	origCmd := hostCmd
	var mountCalls int
	hostCmd = func(name string, args ...string) *exec.Cmd {
		if name == "findmnt" && len(args) > 0 && args[0] == "--mountpoint" {
			return exec.Command("true")
		}
		mountCalls++
		return exec.Command("false")
	}
	t.Cleanup(func() { hostCmd = origCmd })

	_, err := (&Driver{}).NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
		VolumeId:          "vol-1",
		StagingTargetPath: staging,
		TargetPath:        "/var/lib/kubelet/pods/p/mount",
		VolumeCapability: &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{FsType: "ext4"}},
		},
	})
	if err != nil {
		t.Fatalf("idempotent NodePublishVolume failed: %v", err)
	}
	if mountCalls != 0 {
		t.Fatalf("expected 0 blkid/mkfs/mount calls when already mounted, got %d", mountCalls)
	}
}
