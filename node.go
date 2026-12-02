package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// hostCmd wraps exec.Command to run via nsenter into the host mount namespace
// when /host exists (running inside a container), or directly otherwise.
// A variable so tests can answer for the host's tools.
var hostCmd = func(name string, args ...string) *exec.Cmd {
	if _, err := os.Stat("/host/proc/1/ns/mnt"); err == nil {
		// Running in container — use nsenter to execute on host
		nsenterArgs := []string{"--mount=/host/proc/1/ns/mnt", "--", name}
		nsenterArgs = append(nsenterArgs, args...)
		return exec.Command("nsenter", nsenterArgs...)
	}
	return exec.Command(name, args...)
}

// ---------------------------------------------------------------------------
// Node Capabilities
// ---------------------------------------------------------------------------

func (d *Driver) NodeGetCapabilities(ctx context.Context, req *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	caps := []csi.NodeServiceCapability_RPC_Type{
		csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME,
		csi.NodeServiceCapability_RPC_EXPAND_VOLUME,
	}
	var out []*csi.NodeServiceCapability
	for _, c := range caps {
		out = append(out, &csi.NodeServiceCapability{
			Type: &csi.NodeServiceCapability_Rpc{
				Rpc: &csi.NodeServiceCapability_RPC{Type: c},
			},
		})
	}
	return &csi.NodeGetCapabilitiesResponse{Capabilities: out}, nil
}

func (d *Driver) NodeGetInfo(ctx context.Context, req *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	// Use hostnqn as the CSI node ID so ControllerPublishVolume can grant
	// NVMe ACL access directly.  Falls back to the hostname if hostnqn is
	// unavailable (e.g. NVMe tools not installed on the node).
	nodeID := d.nodeNQN
	if nodeID == "" {
		nodeID = d.nodeID
	}
	return &csi.NodeGetInfoResponse{
		NodeId: nodeID,
	}, nil
}

// ---------------------------------------------------------------------------
// NodeStageVolume — connect NVMe-oF and discover the device
// ---------------------------------------------------------------------------

func (d *Driver) NodeStageVolume(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
	volID := req.GetVolumeId()
	stagingPath := req.GetStagingTargetPath()
	pubCtx := req.GetPublishContext()

	targetIP := pubCtx["targetIP"]
	targetPort := pubCtx["targetPort"]
	targetNQN := pubCtx["targetNQN"]
	nguid := pubCtx["nguid"]

	if targetIP == "" || targetNQN == "" || nguid == "" {
		return nil, status.Error(codes.InvalidArgument, "missing NVMe publish context")
	}

	log.Printf("NodeStageVolume: vol=%s nguid=%s target=%s:%s", volID, nguid, targetIP, targetPort)

	// Collect all target IPs.
	allIPs := []string{targetIP}
	if extras := pubCtx["extraTargetIPs"]; extras != "" {
		for _, ip := range strings.Split(extras, ",") {
			ip = strings.TrimSpace(ip)
			if ip != "" {
				allIPs = append(allIPs, ip)
			}
		}
	}

	// Connect to all NVMe-oF targets with retries.
	// NVMe targets reload volume lists periodically (~10s), so a newly
	// created volume may not be available on all targets immediately.
	// Phase 1: retry connects until device is found (up to 30s).
	// Phase 2: keep retrying remaining targets for multipath (up to 15s more).
	connected := make(map[string]bool)
	var dev string
	for attempt := 0; attempt < 30; attempt++ {
		for _, ip := range allIPs {
			if connected[ip] {
				continue
			}
			if err := nvmeConnect(ip, targetPort, targetNQN); err != nil {
				if attempt == 0 || attempt%5 == 0 {
					log.Printf("NodeStageVolume: nvme connect %s attempt %d: %v", ip, attempt, err)
				}
			} else {
				connected[ip] = true
				log.Printf("NodeStageVolume: nvme connect %s succeeded", ip)
			}
		}

		if d, err := findNVMeDeviceOnce(nguid); err == nil {
			dev = d
			break
		}

		time.Sleep(1 * time.Second)
	}

	if dev == "" {
		return nil, status.Errorf(codes.Internal,
			"find NVMe device: no device with nguid %s found after 30s (connected to %d/%d targets)",
			nguid, len(connected), len(allIPs))
	}

	// Phase 2: keep retrying remaining targets for up to 15s to establish
	// all multipath connections. NVMe targets may not have reloaded yet.
	if len(connected) < len(allIPs) {
		for retry := 0; retry < 15; retry++ {
			allConnected := true
			for _, ip := range allIPs {
				if connected[ip] {
					continue
				}
				if err := nvmeConnect(ip, targetPort, targetNQN); err != nil {
					allConnected = false
					if retry%5 == 0 {
						log.Printf("NodeStageVolume: multipath retry %s attempt %d: %v", ip, retry, err)
					}
				} else {
					connected[ip] = true
					log.Printf("NodeStageVolume: nvme connect %s succeeded (multipath)", ip)
				}
			}
			if allConnected {
				break
			}
			time.Sleep(1 * time.Second)
		}
	}

	log.Printf("NodeStageVolume: connected %d/%d targets for vol=%s", len(connected), len(allIPs), volID)

	if err := setNVMeRoundRobin(targetNQN); err != nil {
		log.Printf("NodeStageVolume: warning: could not set iopolicy=round-robin for %s: %v", targetNQN, err)
	} else {
		log.Printf("NodeStageVolume: multipath iopolicy=round-robin set for %s", targetNQN)
	}

	// 3. Write the device path and NQN into the staging directory so
	//    NodePublishVolume can find the device and NodeUnstageVolume can
	//    disconnect the NVMe subsystem.
	if err := os.MkdirAll(stagingPath, 0750); err != nil {
		return nil, status.Errorf(codes.Internal, "mkdir staging: %v", err)
	}
	devFile := filepath.Join(stagingPath, "device")
	if err := os.WriteFile(devFile, []byte(dev), 0640); err != nil {
		return nil, status.Errorf(codes.Internal, "write device file: %v", err)
	}
	nqnFile := filepath.Join(stagingPath, "nqn")
	if err := os.WriteFile(nqnFile, []byte(targetNQN), 0640); err != nil {
		return nil, status.Errorf(codes.Internal, "write nqn file: %v", err)
	}

	log.Printf("NodeStageVolume: staged %s -> %s", volID, dev)
	return &csi.NodeStageVolumeResponse{}, nil
}

// ---------------------------------------------------------------------------
// NodeUnstageVolume — clean up staging directory
// ---------------------------------------------------------------------------

func (d *Driver) NodeUnstageVolume(ctx context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
	stagingPath := req.GetStagingTargetPath()
	log.Printf("NodeUnstageVolume: %s", stagingPath)

	// Read the NQN saved during staging so we can disconnect the subsystem.
	nqnFile := filepath.Join(stagingPath, "nqn")
	if nqnBytes, err := os.ReadFile(nqnFile); err == nil {
		nqn := strings.TrimSpace(string(nqnBytes))
		if nqn != "" {
			log.Printf("NodeUnstageVolume: disconnecting NQN %s", nqn)
			if out, err := hostCmd("nvme", "disconnect", "-n", nqn).CombinedOutput(); err != nil {
				log.Printf("NodeUnstageVolume: nvme disconnect: %s (%v)", out, err)
			}
		}
	}

	_ = os.RemoveAll(stagingPath)
	return &csi.NodeUnstageVolumeResponse{}, nil
}

// ---------------------------------------------------------------------------
// NodePublishVolume — mount/bind the block device into the pod
// ---------------------------------------------------------------------------

func (d *Driver) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	targetPath := req.GetTargetPath()
	stagingPath := req.GetStagingTargetPath()

	// Read device path from staging.
	devFile := filepath.Join(stagingPath, "device")
	devBytes, err := os.ReadFile(devFile)
	if err != nil {
		return nil, status.Errorf(codes.FailedPrecondition,
			"read staged device: %v (was NodeStageVolume called?)", err)
	}
	dev := strings.TrimSpace(string(devBytes))

	volCap := req.GetVolumeCapability()
	if volCap == nil {
		return nil, status.Error(codes.InvalidArgument, "volume capability required")
	}

	if blk := volCap.GetBlock(); blk != nil {
		if isMounted(targetPath) {
			return &csi.NodePublishVolumeResponse{}, nil
		}
		// Raw block volume — bind-mount the device node.
		log.Printf("NodePublishVolume: block %s -> %s", dev, targetPath)
		if err := os.MkdirAll(filepath.Dir(targetPath), 0750); err != nil {
			return nil, status.Errorf(codes.Internal, "mkdir: %v", err)
		}
		// Create the target file for bind mount.
		f, err := os.OpenFile(targetPath, os.O_CREATE, 0640)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "create target: %v", err)
		}
		f.Close()
		out, err := hostCmd("mount", "--bind", dev, targetPath).CombinedOutput()
		if err != nil {
			return nil, status.Errorf(codes.Internal, "bind mount: %s: %v", out, err)
		}
	} else if mnt := volCap.GetMount(); mnt != nil {
		if isMounted(targetPath) {
			return &csi.NodePublishVolumeResponse{}, nil
		}
		// Filesystem volume — mkfs if needed, then mount.
		fsType := mnt.GetFsType()
		if fsType == "" {
			fsType = "ext4"
		}
		log.Printf("NodePublishVolume: mount %s (%s) -> %s", dev, fsType, targetPath)

		// Format if not already formatted.
		if needsFormat(dev) {
			mkfsArgs := []string{"-F"}
			if fsType == "ext4" {
				mkfsArgs = append(mkfsArgs, "-E", "lazy_itable_init=0,lazy_journal_init=0")
			}
			mkfsArgs = append(mkfsArgs, dev)
			cmd := hostCmd("mkfs."+fsType, mkfsArgs...)
			if out, err := cmd.CombinedOutput(); err != nil {
				return nil, status.Errorf(codes.Internal, "mkfs: %s: %v", out, err)
			}
		}

		if err := os.MkdirAll(targetPath, 0750); err != nil {
			return nil, status.Errorf(codes.Internal, "mkdir: %v", err)
		}
		mountFlags := mnt.GetMountFlags()
		args := append([]string{"-t", fsType}, mountFlags...)
		args = append(args, dev, targetPath)
		if out, err := hostCmd("mount", args...).CombinedOutput(); err != nil {
			return nil, status.Errorf(codes.Internal, "mount: %s: %v", out, err)
		}
	}

	return &csi.NodePublishVolumeResponse{}, nil
}

// ---------------------------------------------------------------------------
// NodeUnpublishVolume — unmount from pod
// ---------------------------------------------------------------------------

func (d *Driver) NodeUnpublishVolume(ctx context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	targetPath := req.GetTargetPath()
	log.Printf("NodeUnpublishVolume: %s", targetPath)
	if out, err := hostCmd("umount", targetPath).CombinedOutput(); err != nil {
		log.Printf("NodeUnpublishVolume: umount %s: %s (%v)", targetPath, out, err)
	}
	_ = os.Remove(targetPath)
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

// ---------------------------------------------------------------------------
// NodeExpandVolume — online resize after ControllerExpandVolume
// ---------------------------------------------------------------------------

func (d *Driver) NodeExpandVolume(ctx context.Context, req *csi.NodeExpandVolumeRequest) (*csi.NodeExpandVolumeResponse, error) {
	volPath := req.GetVolumePath()
	log.Printf("NodeExpandVolume: %s", volPath)

	// Detect filesystem type and grow it.
	out, err := hostCmd("findmnt", "-n", "-o", "FSTYPE", "--target", volPath).CombinedOutput()
	if err != nil {
		// Not mounted as filesystem — raw block, nothing to do.
		return &csi.NodeExpandVolumeResponse{}, nil
	}
	fsType := strings.TrimSpace(string(out))

	// Find the device behind the mount.
	devOut, err := hostCmd("findmnt", "-n", "-o", "SOURCE", "--target", volPath).CombinedOutput()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "find device: %v", err)
	}
	dev := strings.TrimSpace(string(devOut))

	// docs/584 — grow the filesystem only once the device has the new size: the host learns it
	// from a target's namespace notice and rescans on its own, after the extend returned. A grow
	// run before that grows nothing, and the claim would report a capacity its filesystem lacks.
	if want := req.GetCapacityRange().GetRequiredBytes(); want > 0 {
		if err := waitForDeviceSize(ctx, dev, want); err != nil {
			return nil, err
		}
	}

	switch fsType {
	case "ext4", "ext3", "ext2":
		if out, err := hostCmd("resize2fs", dev).CombinedOutput(); err != nil {
			return nil, status.Errorf(codes.Internal, "resize2fs: %s: %v", out, err)
		}
	case "xfs":
		if out, err := hostCmd("xfs_growfs", volPath).CombinedOutput(); err != nil {
			return nil, status.Errorf(codes.Internal, "xfs_growfs: %s: %v", out, err)
		}
	}

	return &csi.NodeExpandVolumeResponse{}, nil
}

// docs/584 — how long NodeExpandVolume waits for the device to show the new size, and how often it
// looks. Variables so tests run in milliseconds.
var (
	expandWait = 30 * time.Second
	expandPoll = 500 * time.Millisecond
)

// deviceSize reads a block device's size in bytes on the host.
func deviceSize(dev string) (int64, error) {
	out, err := hostCmd("blockdev", "--getsize64", dev).Output()
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
}

// waitForDeviceSize returns once dev holds at least want bytes, rounded down to whole 512-byte
// sectors (the namespace's size is a count of them). A device still smaller after expandWait is
// Unavailable, so the CO retries the expansion instead of taking a grow that did not happen.
func waitForDeviceSize(ctx context.Context, dev string, want int64) error {
	want &^= 511
	deadline := time.Now().Add(expandWait)
	for {
		size, err := deviceSize(dev)
		if err == nil && size >= want {
			return nil
		}
		if time.Now().After(deadline) {
			if err != nil {
				return status.Errorf(codes.Unavailable, "%s: size unreadable after %v: %v", dev, expandWait, err)
			}
			return status.Errorf(codes.Unavailable, "%s holds %d bytes after %v, %d expected: the host has not seen the new size",
				dev, size, expandWait, want)
		}
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-time.After(expandPoll):
		}
	}
}

// ---------------------------------------------------------------------------
// NVMe helpers
// ---------------------------------------------------------------------------

// nvmeConnect runs `nvme connect` to the Raptyra NVMe target.
func nvmeConnect(ip, port, nqn string) error {
	args := []string{"connect", "-t", "tcp", "-a", ip, "-s", port, "-n", nqn}
	out, err := hostCmd("nvme", args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("nvme connect: %s: %w", strings.TrimSpace(string(out)), err)
	}
	return nil
}

var sysfsOverride string

func sysfsRoot() string {
	if sysfsOverride != "" {
		return sysfsOverride
	}
	if _, err := os.Stat("/host/sys/class/nvme"); err == nil {
		return "/host/sys"
	}
	return "/sys"
}

func isMounted(targetPath string) bool {
	return hostCmd("findmnt", "--mountpoint", targetPath).Run() == nil
}

// setNVMeRoundRobin configures Linux NVMe native multipath to distribute I/O across all targets.
func setNVMeRoundRobin(targetNQN string) error {
	matches, _ := filepath.Glob(filepath.Join(sysfsRoot(), "class/nvme-subsystem/*/subsysnqn"))
	found := false
	for _, path := range matches {
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		if strings.TrimSpace(string(data)) != targetNQN {
			continue
		}
		found = true
		policyPath := filepath.Join(filepath.Dir(path), "iopolicy")
		if cur, err := os.ReadFile(policyPath); err == nil && strings.TrimSpace(string(cur)) == "round-robin" {
			return nil
		}
		if err := os.WriteFile(policyPath, []byte("round-robin\n"), 0644); err != nil {
			return err
		}
	}
	if !found {
		return fmt.Errorf("subsystem %s not found in sysfs", targetNQN)
	}
	return nil
}

// findNVMeDeviceOnce does a single scan for an NVMe device by NGUID/NQN.
// Returns ("", error) if not found yet.
// NQN format must match raptyra-nvme target's CONNECT handler.
func findNVMeDeviceOnce(nguid string) (string, error) {
	nguid = strings.ToLower(nguid)
	targetNQN := "nqn.2024-01.com.raptyra:raptyra." + nguid
	sysPrefix := sysfsRoot()

	// Method 1: Match by subsysnqn on NVMe subsystem (returns multipath head node)
	subsysMatches, _ := filepath.Glob(filepath.Join(sysPrefix, "class/nvme-subsystem/*/subsysnqn"))
	for _, path := range subsysMatches {
		data, err := os.ReadFile(path)
		if err != nil || strings.TrimSpace(string(data)) != targetNQN {
			continue
		}
		nsMatches, _ := filepath.Glob(filepath.Join(filepath.Dir(path), "nvme*n*"))
		for _, nsPath := range nsMatches {
			nsName := filepath.Base(nsPath)
			if !strings.Contains(nsName, "c") {
				return "/dev/" + nsName, nil
			}
		}
	}

	// Method 2: Match by subsysnqn on individual NVMe controllers
	ctrlMatches, _ := filepath.Glob(filepath.Join(sysPrefix, "class/nvme/*/subsysnqn"))
	for _, path := range ctrlMatches {
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		if strings.TrimSpace(string(data)) == targetNQN {
			ctrlName := filepath.Base(filepath.Dir(path))
			nsMatches, _ := filepath.Glob(filepath.Join(sysPrefix, "class/nvme", ctrlName, ctrlName+"*"))
			for _, nsPath := range nsMatches {
				nsName := filepath.Base(nsPath)
				if strings.Contains(nsName, "n") && !strings.Contains(nsName, "c") {
					return "/dev/" + nsName, nil
				}
			}
		}
	}

	// Method 3: Match by nguid (newer kernels)
	nsMatches, _ := filepath.Glob(filepath.Join(sysPrefix, "class/nvme-ns/*/nguid"))
	for _, path := range nsMatches {
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		if strings.TrimSpace(string(data)) == nguid {
			nsName := filepath.Base(filepath.Dir(path))
			return "/dev/" + nsName, nil
		}
	}

	return "", fmt.Errorf("not found")
}

// needsFormat checks if a block device has no filesystem signature.
func needsFormat(dev string) bool {
	out, err := hostCmd("blkid", "-p", "-s", "TYPE", "-o", "value", dev).CombinedOutput()
	if err != nil {
		return true // blkid exits non-zero if no signature found
	}
	return strings.TrimSpace(string(out)) == ""
}
