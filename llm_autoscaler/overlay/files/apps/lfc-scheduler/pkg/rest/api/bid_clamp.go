package api

import (
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"

	mtg "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler/pkg/matchingo"
)

type bidClampSettings struct {
	enabled     bool
	maxIncrease float64
}

func loadBidClampSettings() (bidClampSettings, error) {
	raw := strings.TrimSpace(os.Getenv("LFC_MAX_BID_INCREASE"))
	if raw == "" {
		return bidClampSettings{}, nil
	}
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return bidClampSettings{}, fmt.Errorf("invalid LFC_MAX_BID_INCREASE=%q: %w", raw, err)
	}
	if value < 0.0 {
		return bidClampSettings{}, fmt.Errorf("LFC_MAX_BID_INCREASE must be non-negative, got %f", value)
	}
	return bidClampSettings{
		enabled:     true,
		maxIncrease: value,
	}, nil
}

func clampBuyLimitRequest(
	req Order,
	ob *mtg.OrderBook,
	orderID string,
) (Order, error) {
	settings, err := loadBidClampSettings()
	if err != nil {
		return req, err
	}
	if !settings.enabled || req.Side != BUY || req.Type != LIMIT {
		return req, nil
	}

	reference := 0.0
	if current := ob.GetOrder(orderID); current != nil && current.Side() == mtg.Buy && current.IsLimitOrder() {
		reference = current.Price().Float64()
	}
	if reference <= 0.0 {
		reference = ob.GetBestBid()
	}
	if reference <= 0.0 {
		return req, nil
	}

	allowed := reference + settings.maxIncrease
	if req.Price <= allowed {
		return req, nil
	}

	original := req.Price
	req.Price = allowed
	log.Printf(
		"[TRACE] Clipped BUY limit order=%s instrument=%s locality=%s relTo=%s requested=%.3f effective=%.3f currentBid=%.3f maxIncrease=%.3f book=%s",
		orderID,
		req.Instrument,
		req.Locality,
		req.RelTo,
		original,
		req.Price,
		reference,
		settings.maxIncrease,
		ob.Name,
	)
	return req, nil
}
