package main

import (
	"context"
	"log"
    EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
	spot_style "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/pricing/spot-style"
)

func main() {
	reg := EA.Registry{ CalcPrice: spot_style.Calc }
	opts := EA.FromFlags(reg)
	agent, err := EA.New(context.Background(), opts)
	if err != nil { log.Fatal(err) }
	defer agent.Stop()

	agent.Serve(":8080")
	select {}
}
