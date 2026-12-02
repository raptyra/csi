package main

import (
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
)

// readHostNQN returns the local NVMe hostnqn.  When running in a container
// with the host filesystem mounted at /host, it reads from /host/etc/nvme/hostnqn.
func readHostNQN() string {
	for _, path := range []string{"/host/etc/nvme/hostnqn", "/etc/nvme/hostnqn"} {
		if b, err := os.ReadFile(path); err == nil {
			nqn := strings.TrimSpace(string(b))
			if nqn != "" {
				return nqn
			}
		}
	}
	return ""
}

var (
	endpoint  = flag.String("endpoint", "unix:///csi/csi.sock", "CSI gRPC endpoint")
	nodeID    = flag.String("node-id", "", "Kubernetes node name (set via downward API)")
	apiURL    = flag.String("api", "http://127.0.0.1:9092", "Raptyra Admin REST API URL")
	apiUser   = flag.String("api-user", "admin", "Raptyra API username")
	apiPass   = flag.String("api-password", "", "Raptyra API password")
	apiCA     = flag.String("api-ca", "", "The cluster's admin CA certificate (PEM, `raptyra admin ca`) an https:// --api is checked against (default: $RAPTYRA_API_CA, the Secret's api-ca)")
	targetIP      = flag.String("nvme-target-ip", "", "Raptyra NVMe-oF target IP")
	targetPort    = flag.String("nvme-target-port", "4422", "Raptyra NVMe-oF target TCP port")
	extraTargetIPs = flag.String("nvme-extra-target-ips", "", "Comma-separated additional NVMe target IPs for multipath")
)

func main() {
	flag.Parse()

	if *nodeID == "" {
		name, _ := os.Hostname()
		*nodeID = name
	}

	// docs/706 — the admin API over HTTPS, its certificate checked against the cluster's admin CA.
	ca := *apiCA
	if ca == "" {
		ca = os.Getenv("RAPTYRA_API_CA")
	}
	client, err := NewRaptyraClient(*apiURL, *apiUser, *apiPass, ca)
	if err != nil {
		log.Fatalf("Raptyra admin API: %v", err)
	}
	if strings.HasPrefix(*apiURL, "http://") {
		log.Printf("WARNING: the admin API at %s is plain HTTP: the password and every token cross the network in clear; "+
			"a frontend of 1.6.660 or later serves it over HTTPS (raptyra-csi-secret: api-endpoint https://..., api-ca from "+
			"`raptyra admin ca`)", *apiURL)
	}

	var extraIPs []string
	if *extraTargetIPs != "" {
		for _, ip := range strings.Split(*extraTargetIPs, ",") {
			ip = strings.TrimSpace(ip)
			if ip != "" {
				extraIPs = append(extraIPs, ip)
			}
		}
	}

	nodeNQN := readHostNQN()
	if nodeNQN == "" {
		log.Printf("WARNING: could not read hostnqn from /etc/nvme/hostnqn — ACL grants will not work on this node")
	} else {
		log.Printf("Node hostnqn: %s", nodeNQN)
	}

	drv := &Driver{
		nodeID:         *nodeID,
		nodeNQN:        nodeNQN,
		client:         client,
		targetIP:       *targetIP,
		targetPort:     *targetPort,
		extraTargetIPs: extraIPs,
	}

	// Parse the endpoint scheme and address.
	proto, addr, err := parseEndpoint(*endpoint)
	if err != nil {
		log.Fatalf("Invalid endpoint %q: %v", *endpoint, err)
	}

	// Remove stale socket file for unix endpoints.
	if proto == "unix" {
		os.Remove(addr)
	}

	lis, err := net.Listen(proto, addr)
	if err != nil {
		log.Fatalf("Listen %s://%s: %v", proto, addr, err)
	}

	srv := grpc.NewServer(grpc.UnaryInterceptor(logInterceptor))
	csi.RegisterIdentityServer(srv, drv)
	csi.RegisterControllerServer(srv, drv)
	csi.RegisterNodeServer(srv, drv)

	// Graceful shutdown on SIGINT/SIGTERM.
	go func() {
		c := make(chan os.Signal, 1)
		signal.Notify(c, syscall.SIGINT, syscall.SIGTERM)
		<-c
		log.Println("Shutting down CSI driver...")
		srv.GracefulStop()
	}()

	log.Printf("Raptyra CSI driver v%s listening on %s://%s (node=%s)",
		driverVersion, proto, addr, *nodeID)
	if err := srv.Serve(lis); err != nil {
		log.Fatalf("gRPC serve: %v", err)
	}
}
