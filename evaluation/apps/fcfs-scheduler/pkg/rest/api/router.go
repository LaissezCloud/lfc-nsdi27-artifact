// Package api is the HTTP side of the market. The routes, bodies and status
// codes are described in api/market-api.yaml; this file maps each route to a
// method of the account, market or order service and writes what it returns
// as JSON.
package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/gorilla/mux"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// Result is what a service method returns: the HTTP status and the value to
// send as JSON. When the method also returns an error, the error text is sent
// instead of Body.
type Result struct {
	Code int
	Body interface{}
}

func reply(code int, body interface{}) Result { return Result{Code: code, Body: body} }

// writeJSON sends v as JSON with the given status; a nil v sends no body.
func writeJSON(w http.ResponseWriter, code int, v interface{}) {
	w.Header().Set("Content-Type", "application/json; charset=UTF-8")
	w.WriteHeader(code)
	if v != nil {
		_ = json.NewEncoder(w).Encode(v)
	}
}

// send writes a service outcome: the error text with the service's status on
// failure, the result body otherwise.
func send(w http.ResponseWriter, res Result, err error) {
	if err != nil {
		writeJSON(w, res.Code, err.Error())
		return
	}
	writeJSON(w, res.Code, res.Body)
}

// readOrders decodes a list of orders. A body that is not such a list is a
// 400; an order without one of the needed fields is a 422.
func readOrders(w http.ResponseWriter, r *http.Request) ([]Order, bool) {
	var orders []Order
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&orders); err != nil {
		writeJSON(w, http.StatusBadRequest, err.Error())
		return nil, false
	}
	for _, o := range orders {
		if f := o.firstMissing(); f != "" {
			writeJSON(w, http.StatusUnprocessableEntity, fmt.Sprintf("required field '%s' is zero value.", f))
			return nil, false
		}
	}
	return orders, true
}

// readBookQuery decodes the optional body of an order-book request.
func readBookQuery(w http.ResponseWriter, r *http.Request) (GetOrderBookRequest, bool) {
	var q GetOrderBookRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&q); err != nil && !errors.Is(err, io.EOF) {
		writeJSON(w, http.StatusBadRequest, err.Error())
		return q, false
	}
	return q, true
}

type route struct {
	name, method, path string
	handle             http.HandlerFunc
}

// NewRouter serves the market API with the three services.
func NewRouter(accounts *AccountService, market *MarketService, orders *OrderService) http.Handler {
	v := mux.Vars
	routes := []route{
		{"ListNodes", http.MethodGet, "/instruments", func(w http.ResponseWriter, r *http.Request) {
			res, err := market.ListNodes(r.Context())
			send(w, res, err)
		}},
		{"BookDepth", http.MethodGet, "/order-books/{book}", func(w http.ResponseWriter, r *http.Request) {
			q, ok := readBookQuery(w, r)
			if !ok {
				return
			}
			res, err := market.BookDepth(r.Context(), v(r)["book"], q)
			send(w, res, err)
		}},
		{"FindApp", http.MethodGet, "/apps/{app}", func(w http.ResponseWriter, r *http.Request) {
			res, err := accounts.FindApp(r.Context(), v(r)["app"])
			send(w, res, err)
		}},
		{"ListApps", http.MethodGet, "/apps", func(w http.ResponseWriter, r *http.Request) {
			res, err := accounts.ListApps(r.Context())
			send(w, res, err)
		}},
		{"RegisterApp", http.MethodPost, "/apps/create/{app}", func(w http.ResponseWriter, r *http.Request) {
			res, err := accounts.RegisterApp(r.Context(), v(r)["app"])
			send(w, res, err)
		}},
		{"ListOrders", http.MethodGet, "/trade-orders/{account}", func(w http.ResponseWriter, r *http.Request) {
			res, err := orders.ListOrders(r.Context(), v(r)["account"])
			send(w, res, err)
		}},
		{"PlaceOrders", http.MethodPost, "/trade-orders/{account}", func(w http.ResponseWriter, r *http.Request) {
			list, ok := readOrders(w, r)
			if !ok {
				return
			}
			res, err := orders.PlaceOrders(r.Context(), v(r)["account"], list)
			send(w, res, err)
		}},
		{"FindOrder", http.MethodGet, "/trade-orders/{account}/id/{order}", func(w http.ResponseWriter, r *http.Request) {
			res, err := orders.FindOrder(r.Context(), v(r)["account"], v(r)["order"])
			send(w, res, err)
		}},
		{"ReplaceOrder", http.MethodPost, "/trade-orders/{account}/id/{order}", func(w http.ResponseWriter, r *http.Request) {
			list, ok := readOrders(w, r)
			if !ok {
				return
			}
			res, err := orders.ReplaceOrder(r.Context(), v(r)["account"], v(r)["order"], list)
			send(w, res, err)
		}},
		{"CancelOrder", http.MethodDelete, "/trade-orders/{account}/id/{order}", func(w http.ResponseWriter, r *http.Request) {
			res, err := orders.CancelOrder(r.Context(), v(r)["account"], v(r)["order"])
			send(w, res, err)
		}},
	}

	m := mux.NewRouter().StrictSlash(true)
	for _, rt := range routes {
		var h http.Handler = rt.handle
		h = otelhttp.WithRouteTag(rt.path, h)
		h = logWrites(h, rt.name)
		m.Methods(rt.method).Path(rt.path).Name(rt.name).Handler(h)
	}
	return otelhttp.NewHandler(m, "http.server")
}

// logWrites logs every request that changes state (reads are too frequent).
func logWrites(next http.Handler, name string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		if r.Method != http.MethodGet {
			log.Printf("API | %s %s %s %s", r.Method, r.RequestURI, name, time.Since(start))
		}
	})
}
