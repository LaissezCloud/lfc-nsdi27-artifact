// Package rest builds the market's HTTP server.
package rest

import (
	"net/http"

	"gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/fcfs-scheduler/pkg/rest/api"
	shr "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/fcfs-scheduler/pkg/shared"
)

// NewServer returns the market API server on port 4000; accepted orders are
// passed to the matching goroutine through queue.
func NewServer(queue chan<- shr.Job) http.Server {
	handler := api.NewRouter(
		api.NewAccountService(),
		api.NewMarketService(),
		api.NewOrderService(shr.NewEnqueuer(queue)),
	)
	return http.Server{Addr: ":4000", Handler: handler}
}
