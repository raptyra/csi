package main

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// RaptyraClient wraps the Raptyra Admin REST API with JWT authentication.
type RaptyraClient struct {
	endpoint string
	username string
	password string

	mu    sync.Mutex
	token string

	http *http.Client
}

// Raptyra API response types.

type RaptyraVolume struct {
	ID              string   `json:"id"`
	Name            string   `json:"name"`
	Size            uint64   `json:"size"`
	Replicas        *int     `json:"replicas"`
	NSID            uint32   `json:"nsid"`
	StartObjectID   uint64   `json:"start_object_id"`
	Compression     *string  `json:"compression"`
	SnapshotIDs     []string `json:"snapshot_ids"`
}

type RaptyraSnapshot struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	VolumeID  string `json:"volume_id"`
	Size      uint64 `json:"size"`
	CreatedAt uint64 `json:"created_at"`
}

type RaptyraStats struct {
	TotalCapacity       uint64 `json:"total_capacity"`
	UsedCapacity        uint64 `json:"used_capacity"`
	ProvisionedCapacity uint64 `json:"provisioned_capacity"`
	NumOSDs             int    `json:"num_osds"`
	NumVolumes          int    `json:"num_volumes"`
}

type loginResponse struct {
	Token string `json:"token"`
}

// NewRaptyraClient is a client of the admin API at endpoint. docs/706 — an https:// endpoint's certificate is checked
// against caPEM alone, the cluster's admin CA (`raptyra admin ca`, the Secret's api-ca key), and one without it is
// refused; an http:// endpoint sends the password and every token in clear.
func NewRaptyraClient(endpoint, username, password, caPEM string) (*RaptyraClient, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	switch {
	case strings.HasPrefix(endpoint, "https://"):
		if strings.TrimSpace(caPEM) == "" {
			return nil, fmt.Errorf("the admin API at %s is HTTPS and no CA was given to check its certificate "+
				"against: put the cluster's admin CA (`raptyra admin ca` on a Raptyra node) in raptyra-csi-secret's "+
				"api-ca key", endpoint)
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM([]byte(caPEM)) {
			return nil, fmt.Errorf("api-ca holds no PEM certificate: it takes the output of `raptyra admin ca`")
		}
		transport.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	case strings.HasPrefix(endpoint, "http://"):
	default:
		return nil, fmt.Errorf("the admin API URL %q is neither https:// nor http://", endpoint)
	}
	return &RaptyraClient{
		endpoint: endpoint,
		username: username,
		password: password,
		http: &http.Client{
			Timeout:   30 * time.Second,
			Transport: transport,
		},
	}, nil
}

// ---------------------------------------------------------------------------
// Auth
// ---------------------------------------------------------------------------

func (c *RaptyraClient) login() error {
	body, _ := json.Marshal(map[string]string{
		"username": c.username,
		"password": c.password,
	})
	resp, err := c.http.Post(c.endpoint+"/api/v1/auth/login",
		"application/json", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("login request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("login failed (%d): %s", resp.StatusCode, b)
	}
	var lr loginResponse
	if err := json.NewDecoder(resp.Body).Decode(&lr); err != nil {
		return fmt.Errorf("decode login response: %w", err)
	}
	c.token = lr.Token
	return nil
}

func (c *RaptyraClient) ensureToken() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.token == "" {
		return c.login()
	}
	return nil
}

// doRequest sends an authenticated request. Retries once on 401.
func (c *RaptyraClient) doRequest(method, path string, reqBody interface{}) ([]byte, int, error) {
	if err := c.ensureToken(); err != nil {
		return nil, 0, err
	}

	for attempt := 0; attempt < 2; attempt++ {
		c.mu.Lock()
		usedToken := c.token
		c.mu.Unlock()

		var bodyReader io.Reader
		if reqBody != nil {
			b, _ := json.Marshal(reqBody)
			bodyReader = bytes.NewReader(b)
		}
		req, err := http.NewRequest(method, c.endpoint+path, bodyReader)
		if err != nil {
			return nil, 0, err
		}
		req.Header.Set("Authorization", "Bearer "+usedToken)
		req.Header.Set("Content-Type", "application/json")

		resp, err := c.http.Do(req)
		if err != nil {
			return nil, 0, err
		}
		data, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		if resp.StatusCode == 401 && attempt == 0 {
			c.mu.Lock()
			if c.token == usedToken || c.token == "" {
				_ = c.login()
			}
			c.mu.Unlock()
			continue
		}
		return data, resp.StatusCode, nil
	}
	return nil, 0, fmt.Errorf("request failed after retry")
}

// ---------------------------------------------------------------------------
// Health
// ---------------------------------------------------------------------------

func (c *RaptyraClient) HealthCheck() error {
	resp, err := c.http.Get(c.endpoint + "/api/v1/health")
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("health check returned %d", resp.StatusCode)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Volumes
// ---------------------------------------------------------------------------

func (c *RaptyraClient) CreateVolume(name string, sizeBytes uint64, replicas *int, compression *string) (*RaptyraVolume, error) {
	body := map[string]interface{}{
		"name": name,
		"size": sizeBytes,
	}
	if replicas != nil {
		body["replicas"] = *replicas
	}
	if compression != nil {
		body["compression"] = *compression
	}
	data, code, err := c.doRequest("POST", "/api/v1/volumes", body)
	if err != nil {
		return nil, err
	}
	if code >= 400 {
		return nil, fmt.Errorf("create volume (%d): %s", code, data)
	}
	var vol RaptyraVolume
	if err := json.Unmarshal(data, &vol); err != nil {
		return nil, err
	}
	return &vol, nil
}

func (c *RaptyraClient) DeleteVolume(id string) error {
	data, code, err := c.doRequest("DELETE", "/api/v1/volumes/"+id, nil)
	if err != nil {
		return err
	}
	if code == 404 {
		return nil // already deleted
	}
	if code >= 400 {
		return fmt.Errorf("delete volume (%d): %s", code, data)
	}
	return nil
}

func (c *RaptyraClient) GetVolume(id string) (*RaptyraVolume, error) {
	data, code, err := c.doRequest("GET", "/api/v1/volumes/"+id, nil)
	if err != nil {
		return nil, err
	}
	if code == 404 {
		return nil, nil
	}
	if code >= 400 {
		return nil, fmt.Errorf("get volume (%d): %s", code, data)
	}
	var vol RaptyraVolume
	if err := json.Unmarshal(data, &vol); err != nil {
		return nil, err
	}
	return &vol, nil
}

func (c *RaptyraClient) ExtendVolume(id string, newSizeBytes uint64) error {
	body := map[string]interface{}{"new_size": newSizeBytes}
	data, code, err := c.doRequest("POST", "/api/v1/volumes/"+id+"/extend", body)
	if err != nil {
		return err
	}
	if code >= 400 {
		return fmt.Errorf("extend volume (%d): %s", code, data)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Snapshots
// ---------------------------------------------------------------------------

func (c *RaptyraClient) CreateSnapshot(volumeID, name string) (*RaptyraSnapshot, error) {
	body := map[string]string{"name": name}
	data, code, err := c.doRequest("POST", "/api/v1/volumes/"+volumeID+"/snapshots", body)
	if err != nil {
		return nil, err
	}
	if code >= 400 {
		return nil, fmt.Errorf("create snapshot (%d): %s", code, data)
	}
	var snap RaptyraSnapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return nil, err
	}
	return &snap, nil
}

func (c *RaptyraClient) DeleteSnapshot(id string) error {
	data, code, err := c.doRequest("DELETE", "/api/v1/snapshots/"+id, nil)
	if err != nil {
		return err
	}
	if code == 404 {
		return nil
	}
	if code >= 400 {
		return fmt.Errorf("delete snapshot (%d): %s", code, data)
	}
	return nil
}

// ListSnapshots returns the snapshots of volume volumeID.
func (c *RaptyraClient) ListSnapshots(volumeID string) ([]RaptyraSnapshot, error) {
	data, code, err := c.doRequest("GET", "/api/v1/snapshots?volume_id="+url.QueryEscape(volumeID), nil)
	if err != nil {
		return nil, err
	}
	if code >= 400 {
		return nil, fmt.Errorf("list snapshots (%d): %s", code, data)
	}
	var snaps []RaptyraSnapshot
	if err := json.Unmarshal(data, &snaps); err != nil {
		return nil, err
	}
	return snaps, nil
}

func (c *RaptyraClient) CloneSnapshot(snapshotID, name string) (*RaptyraVolume, error) {
	body := map[string]string{"name": name}
	data, code, err := c.doRequest("POST", "/api/v1/snapshots/"+snapshotID+"/clone", body)
	if err != nil {
		return nil, err
	}
	if code >= 400 {
		return nil, fmt.Errorf("clone snapshot (%d): %s", code, data)
	}
	var vol RaptyraVolume
	if err := json.Unmarshal(data, &vol); err != nil {
		return nil, err
	}
	return &vol, nil
}

// ---------------------------------------------------------------------------
// NVMe Targets (auto-discovery)
// ---------------------------------------------------------------------------

type nvmeTargetsResponse struct {
	Targets []string `json:"targets"`
}

func (c *RaptyraClient) GetNVMeTargets() ([]string, error) {
	data, code, err := c.doRequest("GET", "/api/v1/cluster/nvme-targets", nil)
	if err != nil {
		return nil, err
	}
	if code >= 400 {
		return nil, fmt.Errorf("get nvme targets (%d): %s", code, data)
	}
	var resp nvmeTargetsResponse
	if err := json.Unmarshal(data, &resp); err != nil {
		return nil, err
	}
	return resp.Targets, nil
}

// ---------------------------------------------------------------------------
// Volume ACL
// ---------------------------------------------------------------------------

func (c *RaptyraClient) AllowHost(volID, hostnqn string) error {
	body := map[string]string{"host": hostnqn}
	data, code, err := c.doRequest("POST", "/api/v1/volumes/"+volID+"/acl/allow", body)
	if err != nil {
		return err
	}
	if code >= 400 {
		return fmt.Errorf("allow host (%d): %s", code, data)
	}
	return nil
}

// RevokeError is a revoke the frontend did not confirm: its HTTP status and answer. 503: saved but not yet
// enforced by every NVMe target, retry; 409: the volume's state stops it (an open ACL, a clone still copying).
type RevokeError struct {
	Op     string
	Status int
	Body   string
}

func (e *RevokeError) Error() string { return fmt.Sprintf("%s (%d): %s", e.Op, e.Status, e.Body) }

// DenyHost revokes hostnqn's access to volID. It returns nil once the frontend has confirmed that every NVMe target
// that may serve the host enforces it (docs/635), or when the volume no longer exists (404); a *RevokeError otherwise.
func (c *RaptyraClient) DenyHost(volID, hostnqn string) error {
	body := map[string]string{"host": hostnqn}
	return c.revoke("deny host", "/api/v1/volumes/"+volID+"/acl/deny", body)
}

// CloseAcl revokes every host's access to volID, as DenyHost does one host's.
func (c *RaptyraClient) CloseAcl(volID string) error {
	return c.revoke("close acl", "/api/v1/volumes/"+volID+"/acl/close", nil)
}

func (c *RaptyraClient) revoke(op, path string, body interface{}) error {
	data, code, err := c.doRequest("POST", path, body)
	if err != nil {
		return err
	}
	if code == 404 {
		return nil // the volume no longer exists: nothing serves it
	}
	if code >= 400 {
		return &RevokeError{Op: op, Status: code, Body: string(data)}
	}
	return nil
}

// ---------------------------------------------------------------------------
// Stats
// ---------------------------------------------------------------------------

func (c *RaptyraClient) GetStats() (*RaptyraStats, error) {
	data, code, err := c.doRequest("GET", "/api/v1/cluster/stats", nil)
	if err != nil {
		return nil, err
	}
	if code >= 400 {
		return nil, fmt.Errorf("get stats (%d): %s", code, data)
	}
	var stats RaptyraStats
	if err := json.Unmarshal(data, &stats); err != nil {
		return nil, err
	}
	return &stats, nil
}
