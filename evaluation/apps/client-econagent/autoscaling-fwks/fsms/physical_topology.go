package fsms

import (
	"encoding/json"
	"log"
	"os"
	"strings"
	"sync"
)

// physicalTopologyEnv names the cluster file (the one the market is built
// from) inside a tenant container. It describes the hardware, so the
// simulator's DATA PATH uses it to compute what a placement delivers; tenant
// planning never reads it (a tenant learns placement only through the scopes it
// requests, paper, Design, "Price Discovery").
const physicalTopologyEnv = "LFC_CLUSTER_TOPOLOGY"

type clusterFileNode struct {
	Name     string `json:"name"`
	ScaleOut int    `json:"scale_out"`
	ScaleUp  int    `json:"scale_up"`
	Socket   int    `json:"socket"`
	NUMA     int    `json:"numa"`
}

var (
	physTopoOnce sync.Once
	physTopo     map[string]NodeInfo
)

// physicalTopology returns node name -> physical placement, loaded once. With
// no file every node counts as sharing nothing with any other (the locality
// law then gives no multiplier), the same for every tenant and setting.
func physicalTopology() map[string]NodeInfo {
	physTopoOnce.Do(func() {
		physTopo = map[string]NodeInfo{}
		path := strings.TrimSpace(os.Getenv(physicalTopologyEnv))
		if path == "" {
			log.Printf("[topology] %s unset: no physical placement, every node counts as Anywhere", physicalTopologyEnv)
			return
		}
		b, err := os.ReadFile(path)
		if err != nil {
			log.Printf("[topology] cannot read %s: %v; every node counts as Anywhere", path, err)
			return
		}
		t, err := parsePhysicalTopology(b)
		if err != nil {
			log.Printf("[topology] cannot parse %s: %v; every node counts as Anywhere", path, err)
			return
		}
		physTopo = t
		log.Printf("[topology] physical placement of %d nodes from %s", len(t), path)
	})
	return physTopo
}

func parsePhysicalTopology(b []byte) (map[string]NodeInfo, error) {
	var nodes []clusterFileNode
	if err := json.Unmarshal(b, &nodes); err != nil {
		return nil, err
	}
	out := make(map[string]NodeInfo, len(nodes))
	for _, n := range nodes {
		out[n.Name] = NodeInfo{ScaleOutID: n.ScaleOut, ScaleUpID: n.ScaleUp, SocketID: n.Socket, NumaID: n.NUMA}
	}
	return out, nil
}

// setPhysicalTopologyForTest replaces the loaded placement.
func setPhysicalTopologyForTest(t map[string]NodeInfo) {
	physTopoOnce.Do(func() {})
	physTopo = t
}
