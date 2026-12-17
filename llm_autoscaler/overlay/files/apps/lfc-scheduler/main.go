package main

import (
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
	"strings"
	"time"

	mtg "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler/pkg/matchingo"
	"gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler/pkg/rest"
	shr "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler/pkg/shared"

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

// If there, returns q. If not there, creates and returns q.
func ensure(m map[string]*mtg.OrderBook, key string, parent *mtg.OrderBook) *mtg.OrderBook {
	if q, ok := m[key]; ok {
		return q
	}
	q := mtg.NewOrderBook(key, parent)
	m[key] = q
	return q
}

var queue = make(chan shr.Job, 10000)

var is_scalability_test = false

var rootClient http.Client

var rootTracer trace.Tracer
var rootMeter metric.Meter

func ledgerEvent(kind string, fields map[string]any) {
	endpoint := os.Getenv("LC_DASHBOARD_URL")
	if endpoint == "" { return }
	fields["kind"] = kind
	fields["run_id"] = os.Getenv("LC_RUN_ID")
	fields["source"] = "exchange"
	fields["ts"] = time.Now().UTC().Format(time.RFC3339Nano)
	b, _ := json.Marshal(fields) // before returning: the caller may reuse the map
	go func() {
		req, err := http.NewRequest(http.MethodPost, endpoint+"/events", bytes.NewReader(b)); if err != nil { return }
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req); if err == nil && resp != nil { resp.Body.Close() }
	}()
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

func main() {

	rootClient = http.Client{Timeout: 15 * time.Second, Transport: otelhttp.NewTransport(http.DefaultTransport)}
	_ = TraceInit()

	confPath := flag.String("clustconf", "", "path to JSON cluster config file")
	scaleTest := flag.Bool("scaleTest", false, "whether this is a scalability test")
	flag.Parse()

	f, openerr := os.Open(*confPath)
	if openerr != nil {
		panic("Couldn't find --clustconf : " + *confPath)
	}

	if *scaleTest {
		is_scalability_test = true
		shr.Clients["AUT"] = &shr.TradingAccount{
			AppId:  "app_under_test",
			Orders: make(map[string]struct{})}
	}

	if err := json.NewDecoder(f).Decode(&shr.Nordered); err != nil {
		panic(err)
	}
	f.Close()
	shr.NodeMap = make(map[string]shr.Node)
	for _, n := range shr.Nordered {
		shr.NodeMap[n.Name] = n
	}

	shr.ObByName = make(map[string]*mtg.OrderBook)
	shr.ObByType = make(map[string]*mtg.OrderBook)
	shr.ObByTypeSO = make(map[string]*mtg.OrderBook)           // type|so
	shr.ObByTypeSOSU = make(map[string]*mtg.OrderBook)         // type|so|su
	shr.ObByTypeSOSUSock = make(map[string]*mtg.OrderBook)     // type|so|su|sock
	shr.ObByTypeSOSUSockNUMA = make(map[string]*mtg.OrderBook) // type|so|su|sock|numa

	var ob *mtg.OrderBook
	for _, n := range shr.Nordered {
		ob = ensure(shr.ObByType, n.Type, nil)
		ob = ensure(shr.ObByTypeSO, fmt.Sprintf("%s|so=%d", n.Type, n.ScaleOut), ob)
		ob = ensure(shr.ObByTypeSOSU, fmt.Sprintf("%s|so=%d|su=%d", n.Type, n.ScaleOut, n.ScaleUp), ob)
		ob = ensure(shr.ObByTypeSOSUSock, fmt.Sprintf("%s|so=%d|su=%d|sock=%d", n.Type, n.ScaleOut, n.ScaleUp, n.Socket), ob)
		ob = ensure(shr.ObByTypeSOSUSockNUMA, fmt.Sprintf("%s|so=%d|su=%d|sock=%d|numa=%d", n.Type, n.ScaleOut, n.ScaleUp, n.Socket, n.NUMA), ob)
		ensure(shr.ObByName, n.Name, ob)
	}

	// example: show how many distinct queues were spawned at each level
	fmt.Println("names:", len(shr.ObByName))
	fmt.Println("types:", len(shr.ObByType))
	fmt.Println("type|so:", len(shr.ObByTypeSO))
	fmt.Println("type|so|su:", len(shr.ObByTypeSOSU))
	fmt.Println("type|so|su|sock:", len(shr.ObByTypeSOSUSock))
	fmt.Println("type|so|su|sock|numa:", len(shr.ObByTypeSOSUSockNUMA))

	npg, errg := rootMeter.Float64ObservableGauge(
		"orderbook_price",
		metric.WithDescription("Best bid/ask per symbol"),
	)
	if errg != nil {
		log.Fatal(errg)
	}

	_, errcb := rootMeter.RegisterCallback(
		func(ctx context.Context, obs metric.Observer) error {
			for nodename, ob := range shr.ObByName {
				ledgerEvent("book_snapshot", map[string]any{"instrument": nodename, "side": "bid", "price": ob.GetBestBid(), "best_bid": ob.GetBestBid(), "best_ask": ob.GetBestAsk()})
				ledgerEvent("book_snapshot", map[string]any{"instrument": nodename, "side": "ask", "price": ob.GetBestAsk(), "best_bid": ob.GetBestBid(), "best_ask": ob.GetBestAsk()})
				obs.ObserveFloat64(npg, ob.GetBestAsk(),
					metric.WithAttributes(attribute.String("symbol", nodename), attribute.String("side", "ask")))
				obs.ObserveFloat64(npg, ob.GetBestBid(),
					metric.WithAttributes(attribute.String("symbol", nodename), attribute.String("side", "bid")))
			}
			return nil
		},
		npg,
	)
	if errcb != nil {
		log.Fatal(errcb)
	}

	shr.Clients["MASTER"] = &shr.TradingAccount{
		AppId:  "cloud_madcim",
		Orders: make(map[string]struct{})}
	fmt.Println("MASTER Account Created\n")

	go func() {
		for {
			var err error
			job := <-queue
			switch job.ReqType {
			case shr.CANCEL:
				err = cancel_logic(job)
			case shr.NEWORDER:
				err = new_order_logic(job)
			case shr.REPLACE:
				err = cancel_logic(job)
				err = new_order_logic(job)
			case shr.MREPLACE:
				// **Note:**
				// MASTER orders auto replace
				// and auto-order could've been
				// between master checking and
				// issuing of replace.
				// MASTER orders may be
				// concurrent. all others ack
				rootInfo, _ := shr.LookupRoot(job.OrderID)
				masterSide := rootInfo.Side
				if rootInfo != nil && rootInfo.ROB != nil {
					log.Printf("[TRACE] MREPLACE start order=%s instrument=%s root_side=%s req_side=%s req_price=%s bestBid=%.3f bestAsk=%.3f",
						job.OrderID, rootInfo.ROB.Name, masterSide.String(), job.Body.Side().String(), job.Body.Price().String(),
						rootInfo.ROB.GetBestBid(), rootInfo.ROB.GetBestAsk())
				}
				err = cancel_logic(job)
				// ensure MASTER always sets
				// the same side as they cancel
				job.Body.SetSide(masterSide)
				err = new_order_logic(job)
				if post, ok := shr.LookupRoot(job.OrderID); ok && post != nil && post.ROB != nil {
					log.Printf("[TRACE] MREPLACE end order=%s instrument=%s root_side=%s body_side=%s body_price=%s bestBid=%.3f bestAsk=%.3f",
						job.OrderID, post.ROB.Name, post.Side.String(), job.Body.Side().String(), job.Body.Price().String(),
						post.ROB.GetBestBid(), post.ROB.GetBestAsk())
				}
			default:
			} // switch job.ReqType
			if job.Ack != nil {
				job.Ack <- err
			}
			shr.PrintUtilization()
		} // for
	}()

	// forever loop consumer
	server := rest.NewServer(queue)
	err := server.ListenAndServe()
	if err != nil {
		fmt.Println(err)
	}
}

func cancel_logic(job shr.Job) error {
	var err error
	if rinfo, ok := shr.LookupRoot(job.OrderID); ok {
		rinfo.ROB.CancelOrder(job.OrderID)
		ta := shr.Clients[job.TradingAccID]
		ta.Ordermu.Lock()
		delete(ta.Orders, job.OrderID)
		ta.Ordermu.Unlock()
	} else {
		err = errors.New("Order " + job.OrderID + " wasn't found in RootBook\n")
	}
	return err
}

func new_order_logic(job shr.Job) error {
	var err error
	var done *mtg.Done
	done, err = job.Book.Process(job.Body)
	if err != nil {
		return err
	}
	ledgerEvent("order_submitted", map[string]any{"order_id": job.OrderID, "account_id": job.TradingAccID, "instrument": job.Book.Name, "side": job.Body.Side().String(), "price": job.Body.Price().Float64(), "quantity": job.Body.Quantity().Float64()})
	shr.SetRoot(job.OrderID, &shr.RootInfo{TAID: job.TradingAccID, Side: job.Body.Side(), ROB: job.Book})
	if len(done.Trades) > 0 {
		log.Printf("[TRACE] Processed order account=%s order=%s job_book=%s body_side=%s price=%s trades=%d stored=%v processed=%s left=%s bestBid=%.3f bestAsk=%.3f",
			job.TradingAccID, job.OrderID, job.Book.Name, job.Body.Side().String(), job.Body.Price().String(),
			len(done.Trades), done.Stored, done.Processed.String(), done.Left.String(),
			job.Book.GetBestBid(), job.Book.GetBestAsk())
		for i, trade := range done.Trades {
			owner := "<missing>"
			side := "<missing>"
			instrument := "<missing>"
			if rinfo, ok := shr.LookupRoot(trade.OrderID); ok && rinfo != nil {
				owner = rinfo.TAID
				side = rinfo.Side.String()
				if rinfo.ROB != nil {
					instrument = rinfo.ROB.Name
				}
			}
			log.Printf("[TRACE] Done trade[%d] incoming_order=%s matched_order=%s owner=%s side=%s instrument=%s qty=%s price=%s",
				i, job.OrderID, trade.OrderID, owner, side, instrument, trade.Quantity.String(), trade.Price.String())
			matched := map[string]any{"order_id": job.OrderID, "matched_order_id": trade.OrderID, "instrument": instrument, "price": trade.Price.Float64(), "quantity": trade.Quantity.Float64(), "owner": owner, "matched_side": side, "best_bid": job.Book.GetBestBid(), "best_ask": job.Book.GetBestAsk()}
			ledgerEvent("order_matched", matched)
			ledgerEvent("trade", matched)
		}
	}
	shr.Climu.RLock()
	ta := shr.Clients[job.TradingAccID]
	shr.Climu.RUnlock()

	if len(done.Trades) == 0 {
		ta.Ordermu.Lock()
		ta.Orders[job.OrderID] = struct{}{}
		ta.Ordermu.Unlock()
	} else {
		var appID string
		var takerAppID string
		var soldInstrum string
		var grow_shrink string
		var url, takerUrl string
		var body []byte
		var resp, takerResp *http.Response
		type Payload struct {
			Instrument string `json:"instrument"`
			OrderID    string `json:"order_id"`
		}
		var payload Payload
		var takerPayload Payload
		var oppSide mtg.Side
		var sctx, msctx context.Context
		var sspan, msspan trace.Span
		for i, trade := range done.Trades {
			rinfo, _ := shr.LookupRoot(trade.OrderID)
			if rinfo.Side == mtg.Sell {
				grow_shrink = "shrink"
				soldInstrum = rinfo.ROB.Name
				oppSide = mtg.Buy
			}
			if rinfo.Side == mtg.Buy {
				grow_shrink = "grow"
				oppSide = mtg.Sell
			}
			if rinfo.TAID == "MASTER" {
				// Counter Bid that should not immediately resolve!
				log.Printf("[TRACE] MASTER counterbid pre order=%s instrument=%s maker_side=%s counter_side=%s trade_price=%s bestBid=%.3f bestAsk=%.3f",
					trade.OrderID, rinfo.ROB.Name, rinfo.Side.String(), oppSide.String(), trade.Price.String(),
					rinfo.ROB.GetBestBid(), rinfo.ROB.GetBestAsk())
				cborder := mtg.NewLimitOrder(
					trade.OrderID,  // orderID
					oppSide,        // side
					mtg.FromInt(1), // quantity
					trade.Price,    // price
					mtg.GTC,        // tif
					"",             // oco
				)
				cbdone, cberr := rinfo.ROB.Process(cborder)
				err = cberr
				if err != nil {
					err = errors.New("MASTER Counter-bid failed: " + err.Error())
					return err
				}
				log.Printf("[TRACE] MASTER counterbid post order=%s instrument=%s new_side=%s trades=%d stored=%v processed=%s left=%s bestBid=%.3f bestAsk=%.3f",
					trade.OrderID, rinfo.ROB.Name, oppSide.String(), len(cbdone.Trades), cbdone.Stored,
					cbdone.Processed.String(), cbdone.Left.String(), rinfo.ROB.GetBestBid(), rinfo.ROB.GetBestAsk())
				if len(cbdone.Trades) != 0 {
					log.Printf("[ERR] MASTER counterbid resolved immediately: order=%s instrument=%s side=%s trades=%d",
						trade.OrderID, rinfo.ROB.Name, oppSide.String(), len(cbdone.Trades))
					err = fmt.Errorf("MASTER Counter-bid resulted in %d trades, expected: 0", len(cbdone.Trades))
					return err
				}
				shr.SetRoot(trade.OrderID, &shr.RootInfo{TAID: "MASTER", Side: oppSide, ROB: rinfo.ROB})
				master := shr.Clients["MASTER"]
				master.Ordermu.Lock()
				master.Orders[trade.OrderID] = struct{}{}
				master.Ordermu.Unlock()
			}
			if i == 0 {
				keepMasterCounterbid := false
				if job.TradingAccID == "MASTER" {
					if current, ok := shr.LookupRoot(trade.OrderID); ok &&
						current.TAID == "MASTER" &&
						current.Side == oppSide {
						keepMasterCounterbid = true
					}
				}
				if !keepMasterCounterbid {
					ta.Ordermu.Lock()
					delete(ta.Orders, trade.OrderID)
					ta.Ordermu.Unlock()
				}
				takerAppID = ta.AppId

				msctx, msspan = rootTracer.Start(job.CTX, fmt.Sprintf("%s-success", grow_shrink),
					trace.WithAttributes(
						attribute.String("app_id", takerAppID),
						attribute.String("order_id", trade.OrderID),
						attribute.String("instrument", job.Book.Name),
						attribute.Float64("quantity", trade.Quantity.Float64()),
					),
				)

				fmt.Printf("[DEBUG] New trade AppEntityID: %s Order: %s %s %s of %s: \n",
					takerAppID, trade.OrderID, grow_shrink, trade.Quantity.String(), job.Book.Name)

				// ------------------------
				// Prep Grow-Shrink Success
				// ------------------------

				takerUrl = fmt.Sprintf("http://%s:8080/%s-success", takerAppID, grow_shrink)
				takerPayload.OrderID = trade.OrderID
			} else {
				shr.Climu.RLock()
				ta := shr.Clients[rinfo.TAID]
				shr.Climu.RUnlock()

				sctx, sspan = rootTracer.Start(job.CTX, fmt.Sprintf("%s-success", grow_shrink),
					trace.WithAttributes(
						attribute.String("app_id", ta.AppId),
						attribute.String("order_id", trade.OrderID),
						attribute.String("instrument", rinfo.ROB.Name),
						attribute.Float64("quantity", trade.Quantity.Float64()),
						attribute.Float64("price", trade.Price.Float64()),
					),
				)

				if rinfo.TAID != "MASTER" {
					ta.Ordermu.Lock()
					delete(ta.Orders, trade.OrderID)
					ta.Ordermu.Unlock()
				}
				appID = ta.AppId

				fmt.Printf("[DEBUG] ---------- AppEntityID: %s Order: %s %s %s   @: %s with %s\n",
					appID, trade.OrderID, grow_shrink, trade.Quantity.String(), trade.Price.String(), rinfo.ROB.Name)

				// ------------------------
				// POST Grow-Shrink Success
				// ------------------------
				if grow_shrink == "grow" {
					if appID == "cloud_madcim" {
						shr.SetBusy(soldInstrum, false)
					}
					if takerAppID == "cloud_madcim" {
						shr.SetBusy(soldInstrum, true)
					}
					fmt.Printf("%s TRACE | node: %s from: %s to: %s \n", time.Now().Format("2006-01-02 15:04:05"), soldInstrum, takerAppID, appID)
				} else {
					if appID == "cloud_madcim" {
						shr.SetBusy(soldInstrum, true)
					}
					if takerAppID == "cloud_madcim" {
						shr.SetBusy(soldInstrum, false)
					}
					fmt.Printf("%s TRACE | node: %s from: %s to: %s \n", time.Now().Format("2006-01-02 15:04:05"), soldInstrum, appID, takerAppID)
				}

				if is_scalability_test {
					sspan.AddEvent("scalability_test_active")
					sspan.End()
					continue
				} // ignore posting response since the incoming requests were artificially generated

				url = fmt.Sprintf("http://%s:8080/%s-success", appID, grow_shrink)
				payload.Instrument = soldInstrum
				payload.OrderID = trade.OrderID
				body, err = json.Marshal(payload)
				req, _ := http.NewRequestWithContext(sctx, http.MethodPost, url, bytes.NewReader(body))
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

				takerPayload.Instrument = soldInstrum
				body, err = json.Marshal(payload)
				req, err = http.NewRequestWithContext(msctx, http.MethodPost, takerUrl, bytes.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				takerResp, err = rootClient.Do(req)
				if err != nil {
					fmt.Printf("[ERR]: %s\n", err.Error())
				} else {
					if takerResp.StatusCode < 200 || takerResp.StatusCode >= 300 {
						rb, _ := io.ReadAll(takerResp.Body)
						err = fmt.Errorf("POST %s: status %d: %s", takerUrl, takerResp.StatusCode, strings.TrimSpace(string(rb)))
						if err != nil {
							fmt.Printf("[ERR]: %s\n", err.Error())
						}
					}
					defer takerResp.Body.Close()
				}
				sspan.End()
			}
		}
		msspan.End()
	}
	return err
}
