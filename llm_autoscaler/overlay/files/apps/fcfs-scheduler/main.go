package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	fcfs "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/fcfs-scheduler/pkg/fcfs"
	"gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/fcfs-scheduler/pkg/rest"
	shr "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/fcfs-scheduler/pkg/shared"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

var queue = make(chan shr.Job, 10000)

// Stored for Order Cancellation and Shrink/Grow Notification
type RootInfo struct {
	TAID      string
	ROQ_Claim *shr.Claim
	ROQ_Key   string
	ROQ_Map   map[string][]*shr.Claim
}

var orderRootBook = make(map[string]*RootInfo)

// -----------------------------------------------------------------
//                            TELEMETRY
// -----------------------------------------------------------------

var rootClient http.Client

var rootTracer trace.Tracer
var rootMeter metric.Meter

func ledgerEvent(kind string, fields map[string]any) {
	endpoint := os.Getenv("LC_DASHBOARD_URL"); if endpoint == "" { return }
	fields["kind"] = kind; fields["run_id"] = os.Getenv("LC_RUN_ID"); fields["source"] = "exchange"; fields["ts"] = time.Now().UTC().Format(time.RFC3339Nano)
	b, _ := json.Marshal(fields) // before returning: the caller may reuse the map
	go func() { req, err := http.NewRequest(http.MethodPost, endpoint+"/events", bytes.NewReader(b)); if err != nil { return }; req.Header.Set("Content-Type", "application/json"); resp, err := http.DefaultClient.Do(req); if err == nil && resp != nil { resp.Body.Close() } }()
}

func TraceInit() func(context.Context) error {

	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{}, propagation.Baggage{},
	))

	te, err := otlptracegrpc.New(context.Background(),
		otlptracegrpc.WithEndpoint("otlp_col:4317"),
		otlptracegrpc.WithInsecure())
	if err != nil {
		log.Fatal(err)
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(te, sdktrace.WithBatchTimeout(time.Second)),
	)

	otel.SetTracerProvider(tp)

	rootTracer = tp.Tracer("gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler")

	me, err := otlpmetricgrpc.New(context.Background(),
		otlpmetricgrpc.WithEndpoint("otlp_col:4317"),
		otlpmetricgrpc.WithInsecure())
	if err != nil {
		log.Fatal(err)
	}

	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(me, sdkmetric.WithInterval(5*time.Second))),
	)
	otel.SetMeterProvider(mp)

	rootMeter = mp.Meter("gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler")
	return func(ctx context.Context) error {
		return tp.Shutdown(ctx)
	}
}

// -----------------------------------------------------------------
//                                MAIN
// -----------------------------------------------------------------

func main() {

	// Telemetry Initialization
	rootClient = http.Client{Timeout: 15 * time.Second, Transport: otelhttp.NewTransport(http.DefaultTransport)}
	_ = TraceInit()

	// Flags Initialization
	confPath := flag.String("clustconf", "", "path to JSON cluster config file")
	preemptPath := flag.String("preempt", "", "path to preempt list file")
	nonPreemptPriceFactorDefault := 1.0
	if v := os.Getenv("NON_PREEMPT_PRICE_FACTOR"); v != "" {
		parsed, err := strconv.ParseFloat(v, 64)
		if err != nil {
			log.Fatalf("invalid NON_PREEMPT_PRICE_FACTOR %q: %v", v, err)
		}
		nonPreemptPriceFactorDefault = parsed
	}
	nonPreemptPriceFactor := flag.Float64(
		"non-preempt-price-factor",
		nonPreemptPriceFactorDefault,
		"price multiplier applied to non-preemptor callers when preemption is enabled",
	)
	if *preemptPath == "" {
		if p := os.Getenv("PREEMPT_FILE"); p != "" {
			*preemptPath = p
		}
	}
	flag.Parse()

	f, openerr := os.Open(*confPath)
	if openerr != nil {
		panic("Couldn't find --clustconf : " + *confPath)
	}

	// Nodes Initialization
	var nodes []*shr.Node
	if err := json.NewDecoder(f).Decode(&nodes); err != nil {
		panic(err)
	}
	f.Close()
	shr.NodeMap = make(map[string]*shr.Node)
	for _, n := range nodes {
		shr.NodeMap[n.Name] = n
	}

	// Scheduler Initialization
	fcfs.Sched = fcfs.NewScheduler(nodes)
	fcfs.Sched.NonPreemptPriceFactor = *nonPreemptPriceFactor

	// Preemption Initialization
	if *preemptPath != "" {
		f, err := os.Open(*preemptPath)
		if err != nil {
			log.Fatalf("failed to open preempt list %q: %v", *preemptPath, err)
		}
		defer f.Close()

		scanner := bufio.NewScanner(f)
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			fcfs.Sched.PriorityPatterns = append(fcfs.Sched.PriorityPatterns, line)
		}
		if err := scanner.Err(); err != nil {
			log.Fatalf("error reading preempt list %q: %v", *preemptPath, err)
		}

		if len(fcfs.Sched.PriorityPatterns) > 0 {
			fcfs.Sched.PreemptionEnabled = true
			log.Printf("preemption enabled for %d patterns", len(fcfs.Sched.PriorityPatterns))
		}
	}

	// Cluster Initialization
	for name := range fcfs.Sched.Cluster.ByName {
		fcfs.Sched.State[name] = &fcfs.NodeState{}
	}

	// example: show how many distinct queues were spawned at each level
	fmt.Println("names:", len(fcfs.Sched.Cluster.ByName))
	fmt.Println("types:", len(fcfs.Sched.Cluster.ByType))
	fmt.Println("type|so:", len(fcfs.Sched.Cluster.ByTypeSO))
	fmt.Println("type|so|su:", len(fcfs.Sched.Cluster.ByTypeSOSU))
	fmt.Println("type|so|su|sock:", len(fcfs.Sched.Cluster.ByTypeSOSUSock))
	fmt.Println("type|so|su|sock|numa:", len(fcfs.Sched.Cluster.ByTypeSOSUSockNUMA))

	nbg, errg := rootMeter.Int64ObservableGauge(
		"fcfs.node.busy",
		metric.WithDescription("Whether the node is held by someone is is free"),
	)
	if errg != nil {
		log.Fatal(errg)
	}

	_, errcb := rootMeter.RegisterCallback(
		func(ctx context.Context, obs metric.Observer) error {
			for name, st := range fcfs.Sched.State {
				val := int64(0)
				if st.Busy {
					val = 1
				}
				obs.ObserveInt64(nbg, val,
					metric.WithAttributes(attribute.String("node.name", name)))
			}
			return nil
		},
		nbg,
	)
	if errcb != nil {
		log.Fatal(errcb)
	}

	shr.Clients["MASTER"] = &shr.TradingAccount{
		AppId:  "cloud_madcim",
		Orders: make(map[string]struct{})}
	fmt.Println("MASTER Account Created")

	go func() {
		for {
			var err error
			job := <-queue
			switch job.ReqType {
			case shr.CANCEL:
				err = cancel_logic(job)
			case shr.NEWBUY:
				err = new_buy_logic(job)
			case shr.NEWSELL:
				err = new_sell_logic(job)
			case shr.REPLACE:
				//err = cancel_logic(job)
				err = new_buy_logic(job)
			case shr.MREPLACE:
				// **TODO:**
				// use this for preemption
			default:
			} // switch job.ReqType
			if job.Ack != nil {
				job.Ack <- err
			}
			fcfs.Sched.PrintUtilization()
		} // for
	}()

	// forever loop consumer
	server := rest.NewServer(queue)
	err := server.ListenAndServe()
	if err != nil {
		fmt.Println(err)
	}
}

// -----------------------------------------------------------------
//                            ORDER LOGIC
// -----------------------------------------------------------------

func cancel_logic(job shr.Job) error {
	var err error
	if rinfo, ok := orderRootBook[job.OrderID]; ok {
		q := rinfo.ROQ_Map[rinfo.ROQ_Key]
		for i, elem := range q {
			if elem == rinfo.ROQ_Claim {
				q = append(q[:i], q[i+1:]...)
			}
		}
		rinfo.ROQ_Map[rinfo.ROQ_Key] = q
		ta := shr.Clients[job.TradingAccID]
		ta.Ordermu.Lock()
		delete(ta.Orders, job.OrderID)
		ta.Ordermu.Unlock()
	} else {
		err = errors.New("Order " + job.OrderID + " wasn't found in RootBook\n")
	}
	return err
}

func new_buy_logic(job shr.Job) error {
	shr.Climu.RLock()
	ta := shr.Clients[job.TradingAccID]
	shr.Climu.RUnlock()

	trades, preemptions, err := fcfs.Sched.NewClaim(job.OrderClaim, job.OrderBookKey, job.OrderBookMap)
	if err != nil {
		return err
	}
	ledgerEvent("order_submitted", map[string]any{"order_id": job.OrderID, "account_id": job.TradingAccID, "instrument": job.OrderBookKey, "side": "BUY", "price": job.Price})

	orderRootBook[job.OrderID] = &RootInfo{TAID: job.TradingAccID, ROQ_Claim: job.OrderClaim, ROQ_Key: job.OrderBookKey, ROQ_Map: job.OrderBookMap}

	if len(trades) == 0 { // Track Order, nothing changed but it was enq
		ta.Ordermu.Lock()
		ta.Orders[job.OrderID] = struct{}{}
		ta.Ordermu.Unlock()
	} else {
		var url string
		var err error
		var body []byte
		var req *http.Request
		var resp *http.Response
		type Payload struct {
			Instrument string `json:"instrument"`
			OrderID    string `json:"order_id"`
		}
		var payload, preemptLoad Payload
		for _, preempted := range preemptions {
			fmt.Printf("[DEBUG] Preemption of AppEntityID: %s -> node: %s\n",
				preempted.AppID, preempted.NodeName)

			url = fmt.Sprintf("http://%s:8080/shrink-success", preempted.AppID)
			preemptLoad.Instrument = preempted.NodeName
			preemptLoad.OrderID = "preempted!"
			body, err = json.Marshal(preemptLoad)
			if err != nil {
				fmt.Printf("[ERR]: %s\n", err.Error())
			}
			req, err = http.NewRequestWithContext(context.Background(), http.MethodPost, url, bytes.NewReader(body))
			if err != nil {
				fmt.Printf("[ERR]: %s\n", err.Error())
			}
			req.Header.Set("Content-Type", "application/json")
			resp, err = rootClient.Do(req)
			if err != nil {
				fmt.Printf("[ERR]: %s\n", err.Error())
			} else {
				if resp.StatusCode < 200 || resp.StatusCode >= 300 {
					rb, _ := io.ReadAll(resp.Body)
					err = fmt.Errorf("POST %s: status %d: %s", url, resp.StatusCode, strings.TrimSpace(string(rb)))
					if err != nil {
						fmt.Printf("[ERR]: %s\n", err.Error())
					}
				}
				defer resp.Body.Close()
			}
		} // preempted := range preemptions

		for _, trade := range trades {
			matched := map[string]any{"order_id": job.OrderID, "matched_order_id": trade.OrderID, "instrument": trade.Instrument, "node": trade.NodeName, "quantity": trade.Quantity}
			ledgerEvent("order_matched", matched)
			ledgerEvent("trade", matched)
			fmt.Printf("[DEBUG] New fill AppEntityID: %s Order: %s %s %d of %s: %s\n",
				ta.AppId, trade.OrderID, "grow", trade.Quantity, trade.Instrument, trade.NodeName)

			url = fmt.Sprintf("http://%s:8080/grow-success", ta.AppId)
			payload.Instrument = trade.NodeName
			payload.OrderID = trade.OrderID
			body, err = json.Marshal(payload)
			if err != nil {
				fmt.Printf("[ERR]: %s\n", err.Error())
			}
			req, err = http.NewRequestWithContext(context.Background(), http.MethodPost, url, bytes.NewReader(body))
			if err != nil {
				fmt.Printf("[ERR]: %s\n", err.Error())
			}
			req.Header.Set("Content-Type", "application/json")
			resp, err = rootClient.Do(req)
			if err != nil {
				fmt.Printf("[ERR]: %s\n", err.Error())
			} else {
				if resp.StatusCode < 200 || resp.StatusCode >= 300 {
					rb, _ := io.ReadAll(resp.Body)
					err = fmt.Errorf("POST %s: status %d: %s", url, resp.StatusCode, strings.TrimSpace(string(rb)))
					if err != nil {
						fmt.Printf("[ERR]: %s\n", err.Error())
					}
				}
				defer resp.Body.Close()
			}

		}
	}

	return nil
}

func new_sell_logic(job shr.Job) error {
	shr.Climu.RLock()
	ta := shr.Clients[job.TradingAccID]
	shr.Climu.RUnlock()

	trades, err := fcfs.Sched.Relinquish(job.OrderClaim.Type, ta.AppId)
	if err != nil {
		return err
	}

	var url string
	var body []byte
	var resp *http.Response
	type Payload struct {
		Instrument string `json:"instrument"`
		OrderID    string `json:"order_id"`
	}
	var payload Payload

	fmt.Printf("[DEBUG] New relinq AppEntityID: %s Order: %s %s %d of %s: \n",
		ta.AppId, job.OrderID, "shrink", job.OrderClaim.Amount, job.OrderClaim.Type)

	url = fmt.Sprintf("http://%s:8080/shrink-success", ta.AppId)
	payload.Instrument = job.OrderClaim.Type
	payload.OrderID = job.OrderID
	body, err = json.Marshal(payload)
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, url, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err = rootClient.Do(req)
	if err != nil {
		fmt.Printf("[ERR]: %s\n", err.Error())
	} else {
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			rb, _ := io.ReadAll(resp.Body)
			err = fmt.Errorf("POST %s: status %d: %s", url, resp.StatusCode, strings.TrimSpace(string(rb)))
			if err != nil {
				fmt.Printf("[ERR]: %s\n", err.Error())
			}
		}
		defer resp.Body.Close()
	}

	for _, trade := range trades {
		shr.Climu.RLock()
		ta = shr.Clients[trade.TradingAccID]
		shr.Climu.RUnlock()
		ta.Ordermu.Lock()
		delete(ta.Orders, trade.OrderID)
		ta.Ordermu.Unlock()
		fmt.Printf("[DEBUG] New fill AppEntityID: %s Order: %s %s %d of %s: %s\n",
			ta.AppId, trade.OrderID, "grow", trade.Quantity, trade.Instrument, trade.NodeName)

		url = fmt.Sprintf("http://%s:8080/grow-success", ta.AppId)
		payload.Instrument = trade.NodeName
		payload.OrderID = trade.OrderID
		body, err = json.Marshal(payload)
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, url, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		resp, err = rootClient.Do(req)
		if err != nil {
			fmt.Printf("[ERR]: %s\n", err.Error())
		} else {
			if resp.StatusCode < 200 || resp.StatusCode >= 300 {
				rb, _ := io.ReadAll(resp.Body)
				err = fmt.Errorf("POST %s: status %d: %s", url, resp.StatusCode, strings.TrimSpace(string(rb)))
				if err != nil {
					fmt.Printf("[ERR]: %s\n", err.Error())
				}
			}
			defer resp.Body.Close()
		}

	}

	return nil
}
