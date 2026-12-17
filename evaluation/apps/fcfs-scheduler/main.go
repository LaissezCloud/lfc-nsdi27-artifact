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
	"sort"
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
			if strings.HasPrefix(line, "tiers:") {
				// "tiers: tenant": the fcfs-spot baseline. Every tenant chooses
				// on-demand or spot itself (POST /tier); see fcfs/tiers.go.
				if strings.TrimSpace(strings.TrimPrefix(line, "tiers:")) == "tenant" {
					fcfs.Sched.TierMode = true
				}
				continue
			}
			if strings.HasPrefix(line, "victim:") {
				// "victim: <pattern>" names a preemptible class (paper: inference
				// tenants preempt training tenants). Without victim lines every
				// non-priority tenant is preemptible.
				fcfs.Sched.VictimPatterns = append(fcfs.Sched.VictimPatterns, strings.TrimSpace(strings.TrimPrefix(line, "victim:")))
				continue
			}
			fcfs.Sched.PriorityPatterns = append(fcfs.Sched.PriorityPatterns, line)
		}
		if err := scanner.Err(); err != nil {
			log.Fatalf("error reading preempt list %q: %v", *preemptPath, err)
		}

		if fcfs.Sched.TierMode {
			fcfs.Sched.PreemptionEnabled = true
			log.Printf("tenant-chosen tiers: on-demand (list, priority, preempts spot) and spot (list x %.2f, preemptible)", fcfs.Sched.NonPreemptPriceFactor)
		} else if len(fcfs.Sched.PriorityPatterns) > 0 {
			fcfs.Sched.PreemptionEnabled = true
			log.Printf("preemption enabled for %d priority patterns, victims %v (empty = all non-priority)", len(fcfs.Sched.PriorityPatterns), fcfs.Sched.VictimPatterns)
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
				err = reprice_logic(job)
			case shr.TIER:
				err = tier_logic(job)
			case shr.MREPLACE:
				// **TODO:**
				// use this for preemption
			default:
			} // switch job.ReqType
			if job.Ack != nil {
				job.Ack <- err
			}
			fcfs.Sched.Mu.RLock()
			fcfs.Sched.PrintUtilization()
			fcfs.Sched.Mu.RUnlock()
		} // for
	}()

	// forever loop consumer
	server := rest.NewServer(queue)
	if fcfs.Sched.TierMode {
		mux := http.NewServeMux()
		mux.HandleFunc("/tier", tierHandler)
		mux.Handle("/", server.Handler)
		server.Handler = mux
	}
	err := server.ListenAndServe()
	if err != nil {
		fmt.Println(err)
	}
}

// -----------------------------------------------------------------
//                            ORDER LOGIC
// -----------------------------------------------------------------

// reprice_logic updates the limit of a waiting claim. FCFS does not reorder
// or rebill on a new limit; a limit below the caller's posted price withdraws
// the request, which is reported to the tenant as refused (shr.ErrRefused).
func reprice_logic(job shr.Job) error {
	fcfs.Sched.Mu.Lock()
	defer fcfs.Sched.Mu.Unlock()
	rinfo, ok := orderRootBook[job.OrderID]
	if !ok || rinfo.ROQ_Claim == nil || rinfo.ROQ_Claim.Remaining == 0 {
		return nil // already filled or cancelled: nothing waits
	}
	c := rinfo.ROQ_Claim
	nodes := fcfs.Sched.Cluster.ByType[c.Type]
	if len(nodes) > 0 && !fcfs.Sched.Admits(c.AppID, nodes[0].Price, job.Price) {
		fcfs.RemoveClaim(rinfo.ROQ_Map, rinfo.ROQ_Key, c)
		delete(orderRootBook, job.OrderID)
		shr.Climu.RLock()
		ta := shr.Clients[job.TradingAccID]
		shr.Climu.RUnlock()
		ta.Ordermu.Lock()
		delete(ta.Orders, job.OrderID)
		ta.Ordermu.Unlock()
		ledgerEvent("order_refused", map[string]any{"order_id": job.OrderID, "account_id": job.TradingAccID, "price": job.Price})
		return shr.ErrRefused
	}
	c.Price = job.Price
	return nil
}

func cancel_logic(job shr.Job) error {
	fcfs.Sched.Mu.Lock()
	defer fcfs.Sched.Mu.Unlock()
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

	// Scheduler state changes under the lock; tenants are notified after it is
	// released (their EA reads the order book while handling grow-success).
	fcfs.Sched.Mu.Lock()
	trades, preemptions, err := fcfs.Sched.NewClaim(job.OrderClaim, job.OrderBookKey, job.OrderBookMap)
	if err != nil {
		fcfs.Sched.Mu.Unlock()
		return err
	}
	orderRootBook[job.OrderID] = &RootInfo{TAID: job.TradingAccID, ROQ_Claim: job.OrderClaim, ROQ_Key: job.OrderBookKey, ROQ_Map: job.OrderBookMap}
	if job.OrderClaim.Remaining > 0 { // waits in arrival order: track the open order
		ta.Ordermu.Lock()
		ta.Orders[job.OrderID] = struct{}{}
		ta.Ordermu.Unlock()
	}
	fcfs.Sched.Mu.Unlock()
	ledgerEvent("order_submitted", map[string]any{"order_id": job.OrderID, "account_id": job.TradingAccID, "instrument": job.OrderBookKey, "side": "BUY", "price": job.Price})

	if len(trades) > 0 {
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

	fcfs.Sched.Mu.Lock()
	trades, err := fcfs.Sched.Relinquish(job.OrderClaim.Type, ta.AppId)
	for _, trade := range trades {
		if rinfo, ok := orderRootBook[trade.OrderID]; ok && rinfo.ROQ_Claim != nil && rinfo.ROQ_Claim.Remaining == 0 {
			delete(orderRootBook, trade.OrderID)
		}
	}
	fcfs.Sched.Mu.Unlock()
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

// -----------------------------------------------------------------
//                     TENANT-CHOSEN TIERS (fcfs-spot)
// -----------------------------------------------------------------

type tierRequest struct {
	App  string `json:"app"`
	Type string `json:"type"`
	Tier string `json:"tier"` // empty: quote only
}

// tierHandler answers POST /tier: with "tier" set it records the tenant's
// choice (through the job loop, so it is ordered with orders); it always
// returns the tenant's quote for "type" after the change.
func tierHandler(w http.ResponseWriter, r *http.Request) {
	var req tierRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.App == "" {
		http.Error(w, "need {app, type, tier}", http.StatusBadRequest)
		return
	}
	if req.Tier != "" {
		if req.Tier != fcfs.TierOnDemand && req.Tier != fcfs.TierSpot {
			http.Error(w, "tier must be ondemand or spot", http.StatusBadRequest)
			return
		}
		ack := make(chan error, 1)
		queue <- shr.Job{CTX: r.Context(), ReqType: shr.TIER, OrderClaim: &shr.Claim{AppID: req.App}, Tier: req.Tier, Ack: ack}
		if err := <-ack; err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}
	fcfs.Sched.Mu.RLock()
	q := fcfs.Sched.Quote(req.App, req.Type)
	fcfs.Sched.Mu.RUnlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(q)
}

// tier_logic applies a tenant's tier choice. A tenant that becomes on-demand
// while a request of its waits is served as a new on-demand request would be:
// from nodes held by spot tenants, which are preempted.
func tier_logic(job shr.Job) error {
	app := job.OrderClaim.AppID
	type served struct {
		orderID string
		trades  []fcfs.Fill
		pre     []fcfs.Preempted
	}
	var out []served
	fcfs.Sched.Mu.Lock()
	changed := fcfs.Sched.SetTier(app, job.Tier)
	if changed && job.Tier == fcfs.TierOnDemand {
		ids := make([]string, 0)
		for id, ri := range orderRootBook {
			if ri.ROQ_Claim != nil && ri.ROQ_Claim.AppID == app && ri.ROQ_Claim.Remaining > 0 {
				ids = append(ids, id)
			}
		}
		sort.Strings(ids)
		for _, id := range ids {
			ri := orderRootBook[id]
			trades, pre, err := fcfs.Sched.PreemptFor(ri.ROQ_Claim)
			if err != nil {
				fmt.Printf("[ERR] tier preempt for %s: %v\n", id, err)
				continue
			}
			if len(trades) == 0 {
				continue
			}
			if ri.ROQ_Claim.Remaining == 0 {
				fcfs.RemoveClaim(ri.ROQ_Map, ri.ROQ_Key, ri.ROQ_Claim)
				delete(orderRootBook, id)
				shr.Climu.RLock()
				ta := shr.Clients[ri.TAID]
				shr.Climu.RUnlock()
				if ta != nil {
					ta.Ordermu.Lock()
					delete(ta.Orders, id)
					ta.Ordermu.Unlock()
				}
			}
			out = append(out, served{orderID: id, trades: trades, pre: pre})
		}
	}
	fcfs.Sched.Mu.Unlock()
	fmt.Printf("[DEBUG] Tier AppEntityID: %s -> %s (changed %v, served %d waiting orders)\n", app, job.Tier, changed, len(out))
	ledgerEvent("tier", map[string]any{"app": app, "tier": job.Tier, "changed": changed})
	for _, sv := range out {
		for _, p := range sv.pre {
			fmt.Printf("[DEBUG] Preemption of AppEntityID: %s -> node: %s\n", p.AppID, p.NodeName)
			postNotice(fmt.Sprintf("http://%s:8080/shrink-success", p.AppID), p.NodeName, "preempted!")
		}
		for _, t := range sv.trades {
			matched := map[string]any{"order_id": sv.orderID, "matched_order_id": t.OrderID, "instrument": t.Instrument, "node": t.NodeName, "quantity": t.Quantity}
			ledgerEvent("order_matched", matched)
			ledgerEvent("trade", matched)
			fmt.Printf("[DEBUG] New fill AppEntityID: %s Order: %s %s %d of %s: %s\n", app, t.OrderID, "grow", t.Quantity, t.Instrument, t.NodeName)
			postNotice(fmt.Sprintf("http://%s:8080/grow-success", app), t.NodeName, t.OrderID)
		}
	}
	return nil
}

// postNotice sends a grow-success / shrink-success notice to a tenant's EA.
func postNotice(url, instrument, orderID string) {
	body, err := json.Marshal(map[string]string{"instrument": instrument, "order_id": orderID})
	if err != nil {
		fmt.Printf("[ERR]: %s\n", err.Error())
		return
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		fmt.Printf("[ERR]: %s\n", err.Error())
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := rootClient.Do(req)
	if err != nil {
		fmt.Printf("[ERR]: %s\n", err.Error())
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		rb, _ := io.ReadAll(resp.Body)
		fmt.Printf("[ERR]: POST %s: status %d: %s\n", url, resp.StatusCode, strings.TrimSpace(string(rb)))
	}
}
