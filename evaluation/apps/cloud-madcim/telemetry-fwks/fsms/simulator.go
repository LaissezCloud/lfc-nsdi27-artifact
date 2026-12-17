package fsms
import (
    MD "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/cloud-madcim/madcim"
)

type Simulator interface {
    Profiled_marginal_util_availability (MD.NodeSpec, string) float64 
    Profiled_marginal_util_tput         (MD.NodeSpec, string) float64 

    // Checkpointing Helpers
    Time_till_next_checkpoint  (MD.NodeSpec) float64 
    Time_since_last_checkpoint (MD.NodeSpec) float64 

    // Redundancy Helpers
    In_redundant_buffer_zone (MD.NodeSpec) bool

    // General Helpers
    Cold_start_time (MD.NodeSpec) float64
}
