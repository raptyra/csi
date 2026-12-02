package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ---------------------------------------------------------------------------
// Controller Capabilities
// ---------------------------------------------------------------------------

func (d *Driver) ControllerGetCapabilities(ctx context.Context, req *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
	caps := []csi.ControllerServiceCapability_RPC_Type{
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
		csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME,
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT,
		csi.ControllerServiceCapability_RPC_EXPAND_VOLUME,
		csi.ControllerServiceCapability_RPC_CLONE_VOLUME,
	}
	var out []*csi.ControllerServiceCapability
	for _, c := range caps {
		out = append(out, &csi.ControllerServiceCapability{
			Type: &csi.ControllerServiceCapability_Rpc{
				Rpc: &csi.ControllerServiceCapability_RPC{Type: c},
			},
		})
	}
	return &csi.ControllerGetCapabilitiesResponse{Capabilities: out}, nil
}

// ---------------------------------------------------------------------------
// CreateVolume
// ---------------------------------------------------------------------------

func (d *Driver) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	name := req.GetName()
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "volume name required")
	}

	// Capacity.
	var sizeBytes uint64 = 1 << 30 // default 1 GiB
	if capRange := req.GetCapacityRange(); capRange != nil {
		if capRange.GetRequiredBytes() > 0 {
			sizeBytes = uint64(capRange.GetRequiredBytes())
		}
	}

	// StorageClass parameters.
	params := req.GetParameters()
	var replicas *int
	var compression *string
	if v, ok := params["replicas"]; ok {
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil || n < 1 {
			return nil, status.Errorf(codes.InvalidArgument, "invalid replicas %q", v)
		}
		replicas = &n
	}
	if v, ok := params["compression"]; ok {
		compression = &v
	}

	// Idempotency: check if the volume already exists.
	volName := "csi-" + name
	existing, _ := d.client.GetVolume(volName)
	if existing != nil {
		if existing.Size != sizeBytes {
			return nil, status.Errorf(codes.AlreadyExists,
				"volume %s exists with size %d (requested %d)",
				name, existing.Size, sizeBytes)
		}
		resp := volumeResponse(existing, d.targetIP)
		// docs/574 — a volume made from a source says so on a retry too: the provisioner takes a
		// response without the content source it asked for as a failure and deletes the volume.
		if src := req.GetVolumeContentSource(); src != nil {
			resp.Volume.ContentSource = src
			// A PVC-from-PVC clone whose copy outlived an earlier attempt's wait is found published
			// here: its throwaway snapshot is deleted now.
			if volSrc := src.GetVolume(); volSrc != nil {
				if err := d.deleteTempCloneSnapshots(volSrc.GetVolumeId(), name); err != nil {
					log.Printf("CreateVolume: warning: failed to delete temp clone snapshot of %s: %v", volName, err)
				}
			}
		}
		return resp, nil
	}

	// Check if creating from a snapshot (clone).
	if src := req.GetVolumeContentSource(); src != nil {
		if snapSrc := src.GetSnapshot(); snapSrc != nil {
			snapID := snapSrc.GetSnapshotId()
			log.Printf("CreateVolume: %s from snapshot %s (%d bytes)", volName, snapID, sizeBytes)
			vol, err := d.client.CloneSnapshot(snapID, volName)
			if err != nil {
				return nil, status.Errorf(codes.Internal, "Raptyra clone snapshot: %v", err)
			}
			if !d.waitForVolumePublished(ctx, vol.ID) {
				return nil, status.Errorf(codes.DeadlineExceeded,
					"clone of snapshot %s did not become ready within %v; its copy goes on", snapID,
					time.Duration(clonePollAttempts)*clonePollInterval)
			}
			resp := volumeResponse(vol, d.targetIP)
			resp.Volume.ContentSource = &csi.VolumeContentSource{
				Type: &csi.VolumeContentSource_Snapshot{
					Snapshot: &csi.VolumeContentSource_SnapshotSource{
						SnapshotId: snapID,
					},
				},
			}
			return resp, nil
		}
		// Direct PVC-from-PVC clone (dataSource: {kind: PersistentVolumeClaim}).
		// Raptyra has no native volume-to-volume clone op, so — same trick the
		// Cinder driver's create_cloned_volume already uses in production —
		// take a throwaway snapshot of the source and clone THAT. The frontend
		// withholds the clone's record until its background copy is done
		// (GetVolume 404s the whole time), and the copy reads from the snapshot
		// until then.
		//
		// docs/574 — so the snapshot is deleted only once the clone is published,
		// here or by the retry that finds it (above). It was deleted after the wait
		// whether or not the clone was ready: before docs/570 that tore a clone
		// copying longer than the wait, and since docs/570 the frontend refuses the
		// delete, and the snapshot was left behind.
		if volSrc := src.GetVolume(); volSrc != nil {
			srcID := volSrc.GetVolumeId()
			snapName := tempCloneSnapshotName(name)
			log.Printf("CreateVolume: %s cloning PVC %s -> %s (via temp snapshot)", volName, srcID, volName)
			snap, created, err := d.tempCloneSnapshot(srcID, snapName)
			if err != nil {
				return nil, status.Errorf(codes.Internal, "Raptyra snapshot source volume for clone: %v", err)
			}
			vol, err := d.client.CloneSnapshot(snap.ID, volName)
			if err != nil {
				// A snapshot an earlier attempt took may still be read by that attempt's clone,
				// copying under this name: it is kept for it.
				if created {
					_ = d.client.DeleteSnapshot(snap.ID)
				}
				return nil, status.Errorf(codes.Internal, "Raptyra clone volume: %v", err)
			}
			// Clone's background copy runs async; GetVolume 404s until the
			// frontend persists it (copy-complete). Poll with the same
			// bound Cinder's create_cloned_volume uses (60s).
			if !d.waitForVolumePublished(ctx, vol.ID) {
				return nil, status.Errorf(codes.DeadlineExceeded,
					"clone of PVC %s did not become ready within %v; its copy goes on", srcID,
					time.Duration(clonePollAttempts)*clonePollInterval)
			}
			if delErr := d.deleteTempCloneSnapshots(srcID, name); delErr != nil {
				log.Printf("CreateVolume: warning: failed to delete temp clone snapshot %s: %v", snap.ID, delErr)
			}
			resp := volumeResponse(vol, d.targetIP)
			resp.Volume.ContentSource = &csi.VolumeContentSource{
				Type: &csi.VolumeContentSource_Volume{
					Volume: &csi.VolumeContentSource_VolumeSource{
						VolumeId: srcID,
					},
				},
			}
			return resp, nil
		}
	}

	// Create via Raptyra API.
	log.Printf("CreateVolume: %s (%d bytes)", volName, sizeBytes)
	vol, err := d.client.CreateVolume(volName, sizeBytes, replicas, compression)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "Raptyra create volume: %v", err)
	}

	return volumeResponse(vol, d.targetIP), nil
}

// ---------------------------------------------------------------------------
// DeleteVolume
// ---------------------------------------------------------------------------

func (d *Driver) DeleteVolume(ctx context.Context, req *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
	volID := req.GetVolumeId()
	if volID == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID required")
	}

	log.Printf("DeleteVolume: %s", volID)
	if err := d.client.DeleteVolume(volID); err != nil {
		return nil, status.Errorf(codes.Internal, "Raptyra delete volume: %v", err)
	}
	return &csi.DeleteVolumeResponse{}, nil
}

// ---------------------------------------------------------------------------
// ControllerPublishVolume (attach)
// ---------------------------------------------------------------------------

func (d *Driver) ControllerPublishVolume(ctx context.Context, req *csi.ControllerPublishVolumeRequest) (*csi.ControllerPublishVolumeResponse, error) {
	volID := req.GetVolumeId()
	if volID == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID required")
	}

	// NodeGetInfo returns the hostnqn as the node ID so we can grant ACL here.
	hostnqn := req.GetNodeId()

	vol, err := d.client.GetVolume(volID)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "Raptyra get volume: %v", err)
	}
	if vol == nil {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", volID)
	}

	// Grant the node NVMe access before returning publish context.
	// Raptyra volumes default to deny-all; without this grant the node's
	// nvme connect will be rejected with CONNECT_INVALID_HOST.
	if hostnqn != "" {
		if err := d.client.AllowHost(volID, hostnqn); err != nil {
			return nil, status.Errorf(codes.Internal, "Raptyra ACL allow-host: %v", err)
		}
		log.Printf("ControllerPublishVolume: ACL granted vol=%s node=%s", volID, hostnqn)
	} else {
		log.Printf("ControllerPublishVolume: no hostnqn for node %s, skipping ACL grant", req.GetNodeId())
	}

	// Per-volume NQN: each volume gets its own NVMe subsystem.
	// Dashes stripped from UUID to avoid Linux kernel UUID pattern detection.
	// NQN format must match raptyra-nvme target's CONNECT handler — see
	// crates/nvme/src/target.rs which expects "raptyra:raptyra.<hex>".
	nguid := strings.ReplaceAll(vol.ID, "-", "")
	volNQN := "nqn.2024-01.com.raptyra:raptyra." + nguid

	// Auto-discover all NVMe targets from the cluster.
	// Falls back to configured targetIP + extraTargetIPs if API fails.
	primaryIP := d.targetIP
	var extraIPs []string
	if targets, err := d.client.GetNVMeTargets(); err == nil && len(targets) > 0 {
		// Parse "ip:port" entries; use first as primary, rest as extras.
		var discovered []string
		for _, addr := range targets {
			if idx := strings.LastIndex(addr, ":"); idx > 0 {
				discovered = append(discovered, addr[:idx])
			} else {
				discovered = append(discovered, addr)
			}
		}
		if len(discovered) > 0 {
			primaryIP = discovered[0]
			extraIPs = discovered[1:]
			log.Printf("ControllerPublishVolume: auto-discovered %d NVMe targets: %v",
				len(discovered), discovered)
		}
	} else {
		if err != nil {
			log.Printf("ControllerPublishVolume: NVMe target discovery failed (%v), using config", err)
		} else {
			log.Printf("ControllerPublishVolume: NVMe target discovery returned no targets, using config")
		}
		extraIPs = d.extraTargetIPs
	}

	pubCtx := map[string]string{
		"targetIP":   primaryIP,
		"targetPort": d.targetPort,
		"targetNQN":  volNQN,
		"nguid":      nguid,
		"volumeID":   vol.ID,
	}
	if len(extraIPs) > 0 {
		pubCtx["extraTargetIPs"] = strings.Join(extraIPs, ",")
	}

	return &csi.ControllerPublishVolumeResponse{
		PublishContext: pubCtx,
	}, nil
}

// ---------------------------------------------------------------------------
// ControllerUnpublishVolume (detach) — revoke NVMe ACL
// ---------------------------------------------------------------------------

// ControllerUnpublishVolume is the fence (docs/635): once it answers, the CO may attach the volume to another node,
// so it answers only when the frontend confirms that every NVMe target that may serve the node enforces the revoke.
// It used to log a failed revoke and answer success, and the frontend answered a revoke before any target had
// applied it. A volume that no longer exists is unpublished. With no node ID, the volume is unpublished from every
// node (CSI spec): its ACL is closed.
func (d *Driver) ControllerUnpublishVolume(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest) (*csi.ControllerUnpublishVolumeResponse, error) {
	volID := req.GetVolumeId()
	hostnqn := req.GetNodeId()
	if volID == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID required")
	}

	var err error
	if hostnqn != "" {
		err = d.client.DenyHost(volID, hostnqn)
	} else {
		err = d.client.CloseAcl(volID)
	}
	if err != nil {
		log.Printf("ControllerUnpublishVolume: revoke vol=%s node=%q not confirmed: %v", volID, hostnqn, err)
		return nil, status.Errorf(revokeCode(err), "Raptyra revoke vol=%s node=%q not confirmed: %v", volID, hostnqn, err)
	}
	log.Printf("ControllerUnpublishVolume: ACL revoked vol=%s node=%q", volID, hostnqn)
	return &csi.ControllerUnpublishVolumeResponse{}, nil
}

// revokeCode is the gRPC code for a revoke the frontend did not confirm. The CO retries either way.
func revokeCode(err error) codes.Code {
	var re *RevokeError
	if errors.As(err, &re) && re.Status == http.StatusConflict {
		return codes.FailedPrecondition // an open ACL, or a clone still copying
	}
	if errors.As(err, &re) && re.Status != http.StatusServiceUnavailable {
		return codes.Internal
	}
	return codes.Unavailable // not yet enforced by every target, or the frontend did not answer
}

// ---------------------------------------------------------------------------
// ControllerExpandVolume
// ---------------------------------------------------------------------------

func (d *Driver) ControllerExpandVolume(ctx context.Context, req *csi.ControllerExpandVolumeRequest) (*csi.ControllerExpandVolumeResponse, error) {
	volID := req.GetVolumeId()
	if volID == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID required")
	}
	capRange := req.GetCapacityRange()
	if capRange == nil || capRange.GetRequiredBytes() == 0 {
		return nil, status.Error(codes.InvalidArgument, "capacity required")
	}
	newSize := uint64(capRange.GetRequiredBytes())

	log.Printf("ControllerExpandVolume: %s -> %d bytes", volID, newSize)
	if err := d.client.ExtendVolume(volID, newSize); err != nil {
		return nil, status.Errorf(codes.Internal, "Raptyra extend volume: %v", err)
	}

	return &csi.ControllerExpandVolumeResponse{
		CapacityBytes:         int64(newSize),
		NodeExpansionRequired: true,
	}, nil
}

// ---------------------------------------------------------------------------
// ValidateVolumeCapabilities
// ---------------------------------------------------------------------------

func (d *Driver) ValidateVolumeCapabilities(ctx context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID required")
	}
	return &csi.ValidateVolumeCapabilitiesResponse{
		Confirmed: &csi.ValidateVolumeCapabilitiesResponse_Confirmed{
			VolumeCapabilities: req.GetVolumeCapabilities(),
		},
	}, nil
}

// ---------------------------------------------------------------------------
// Snapshots
// ---------------------------------------------------------------------------

func (d *Driver) CreateSnapshot(ctx context.Context, req *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error) {
	srcVolID := req.GetSourceVolumeId()
	snapName := req.GetName()
	if srcVolID == "" || snapName == "" {
		return nil, status.Error(codes.InvalidArgument, "source volume ID and snapshot name required")
	}

	csiSnapName := "csi-" + snapName
	log.Printf("CreateSnapshot: %s on volume %s", csiSnapName, srcVolID)

	snap, err := d.client.CreateSnapshot(srcVolID, csiSnapName)
	if err != nil {
		// docs/948 — an earlier attempt's snapshot holds the name: that attempt's answer was lost (a timeout,
		// a frontend restarted mid-create), and the frontend refuses a second create of the name for good,
		// since nothing records whether the first completed (docs/311, docs/636). The name is this request's
		// alone, and that snapshot was never reported: it is deleted and taken again.
		earlier, listErr := d.snapshotNamed(srcVolID, csiSnapName)
		if listErr != nil || earlier == nil {
			return nil, status.Errorf(codes.Internal, "Raptyra create snapshot: %v", err)
		}
		log.Printf("CreateSnapshot: %s holds %s from an earlier attempt whose answer was lost: deleting it and taking it again",
			earlier.ID, csiSnapName)
		if delErr := d.client.DeleteSnapshot(earlier.ID); delErr != nil {
			return nil, status.Errorf(codes.Internal,
				"Raptyra create snapshot: %v; the earlier attempt's snapshot %s could not be deleted: %v", err, earlier.ID, delErr)
		}
		if snap, err = d.client.CreateSnapshot(srcVolID, csiSnapName); err != nil {
			return nil, status.Errorf(codes.Internal, "Raptyra create snapshot: %v", err)
		}
	}

	createdAt := timestamppb.Now()
	if snap.CreatedAt > 0 {
		createdAt = timestamppb.New(time.Unix(int64(snap.CreatedAt), 0))
	}

	return &csi.CreateSnapshotResponse{
		Snapshot: &csi.Snapshot{
			SnapshotId:     snap.ID,
			SourceVolumeId: srcVolID,
			SizeBytes:      int64(snap.Size),
			CreationTime:   createdAt,
			ReadyToUse:     true,
		},
	}, nil
}

func (d *Driver) DeleteSnapshot(ctx context.Context, req *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error) {
	snapID := req.GetSnapshotId()
	if snapID == "" {
		return nil, status.Error(codes.InvalidArgument, "snapshot ID required")
	}
	log.Printf("DeleteSnapshot: %s", snapID)
	if err := d.client.DeleteSnapshot(snapID); err != nil {
		return nil, status.Errorf(codes.Internal, "Raptyra delete snapshot: %v", err)
	}
	return &csi.DeleteSnapshotResponse{}, nil
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// How long a PVC-from-PVC clone is waited for before CreateVolume returns, to be asked again
// (variables so the tests can shorten them).
var (
	clonePollAttempts = 60
	clonePollInterval = time.Second
)

// tempCloneSnapshotName names the throwaway snapshot a PVC-from-PVC clone of CSI volume `name`
// copies from.
func tempCloneSnapshotName(name string) string {
	return fmt.Sprintf("csi-clone-tmp-%s", name)
}

// waitForVolumePublished polls GetVolume until an async clone finishes copying and is persisted.
func (d *Driver) waitForVolumePublished(ctx context.Context, volID string) bool {
	for attempt := 0; attempt < clonePollAttempts; attempt++ {
		if v, _ := d.client.GetVolume(volID); v != nil {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(clonePollInterval):
		}
	}
	return false
}

// snapshotNamed returns the snapshot of srcID named name, or nil if it has none.
func (d *Driver) snapshotNamed(srcID, name string) (*RaptyraSnapshot, error) {
	snaps, err := d.client.ListSnapshots(srcID)
	if err != nil {
		return nil, err
	}
	for i := range snaps {
		if snaps[i].Name == name && snaps[i].VolumeID == srcID {
			return &snaps[i], nil
		}
	}
	return nil, nil
}

// tempCloneSnapshot takes the clone's throwaway snapshot of srcID, or finds the one an earlier
// attempt took (docs/574): the frontend refuses a second snapshot of that name. `created` says
// whether this attempt took it.
//
// docs/948 — the earlier attempt's snapshot is reused only while that attempt's clone still copies
// from it, which the frontend says by refusing its delete (docs/570). Otherwise nothing stands on it,
// and it may be a snapshot whose create's answer was lost, which the frontend cannot show was
// completed (docs/311, docs/636): it is deleted and taken again, and the clone copies from that.
func (d *Driver) tempCloneSnapshot(srcID, snapName string) (snap *RaptyraSnapshot, created bool, err error) {
	snap, err = d.client.CreateSnapshot(srcID, snapName)
	if err == nil {
		return snap, true, nil
	}
	earlier, listErr := d.snapshotNamed(srcID, snapName)
	if listErr != nil {
		return nil, false, fmt.Errorf("%v (and listing %s's snapshots failed: %v)", err, srcID, listErr)
	}
	if earlier == nil {
		return nil, false, err
	}
	if delErr := d.client.DeleteSnapshot(earlier.ID); delErr != nil {
		log.Printf("CreateVolume: reusing temp clone snapshot %s of %s from an earlier attempt (its delete was refused: %v)",
			earlier.ID, srcID, delErr)
		return earlier, false, nil
	}
	snap, err = d.client.CreateSnapshot(srcID, snapName)
	if err != nil {
		return nil, false, err
	}
	log.Printf("CreateVolume: took temp clone snapshot %s of %s again in place of %s, an earlier attempt's that no clone read",
		snap.ID, srcID, earlier.ID)
	return snap, true, nil
}

// deleteTempCloneSnapshots deletes the throwaway snapshots of srcID a clone of CSI volume
// `name` copied from (docs/574). Called once the clone is published: until then its copy reads
// from the snapshot, and the frontend refuses the delete (docs/570).
func (d *Driver) deleteTempCloneSnapshots(srcID, name string) error {
	snaps, err := d.client.ListSnapshots(srcID)
	if err != nil {
		return err
	}
	for _, s := range snaps {
		if s.Name == tempCloneSnapshotName(name) && s.VolumeID == srcID {
			if err := d.client.DeleteSnapshot(s.ID); err != nil {
				return err
			}
		}
	}
	return nil
}

func volumeResponse(vol *RaptyraVolume, targetIP string) *csi.CreateVolumeResponse {
	return &csi.CreateVolumeResponse{
		Volume: &csi.Volume{
			VolumeId:      vol.ID,
			CapacityBytes: int64(vol.Size),
			AccessibleTopology: []*csi.Topology{
				{Segments: map[string]string{"raptyra.csi.driver/target": targetIP}},
			},
		},
	}
}
