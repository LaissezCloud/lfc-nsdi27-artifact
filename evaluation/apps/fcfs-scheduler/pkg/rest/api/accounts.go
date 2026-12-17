package api

import (
	"context"
	"errors"
	"github.com/google/uuid"
	"net/http"

	shr "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/fcfs-scheduler/pkg/shared"
)

// AccountService registers tenants (apps) and gives each a trading account.
type AccountService struct {
}

// NewAccountService returns the account service; its state lives in shr.Clients.
func NewAccountService() *AccountService {
	return &AccountService{}
}

// FindApp returns the trading account of the app registered as appID.
func (s *AccountService) FindApp(ctx context.Context, appID string) (Result, error) {
	shr.Climu.RLock()
	for taid, ta := range shr.Clients {
		if ta.AppId == appID {
			shr.Climu.RUnlock()
			return reply(http.StatusOK, taid), nil
		}
	}
	shr.Climu.RUnlock()

	return reply(http.StatusNotFound, nil), errors.New("Could not find an exisitng clients with appEntityExternalId: " + appID)
}

// ListApps lists every app with its trading account and number of open orders.
func (s *AccountService) ListApps(ctx context.Context) (Result, error) {

	type AppReturn struct {
		AppId  string
		TradId string
		NumOrd int
	}
	var apps = make([]AppReturn, 0)

	shr.Climu.RLock()
	for taid, ta := range shr.Clients {
		ta.Ordermu.RLock()
		apps = append(apps, AppReturn{AppId: ta.AppId, TradId: taid, NumOrd: len(ta.Orders)})
		ta.Ordermu.RUnlock()
	}
	shr.Climu.RUnlock()

	return reply(http.StatusOK, apps), nil
}

// RegisterApp creates a trading account for a new app and returns its id.
func (s *AccountService) RegisterApp(ctx context.Context, appName string) (Result, error) {
	_, notfound := s.FindApp(ctx, appName)
	if notfound == nil {
		return reply(http.StatusBadRequest, nil), errors.New("Client with AppID: " + appName + " already exists.")
	}

	newTradingAccountId := uuid.New().String()
	shr.Climu.Lock()
	shr.Clients[newTradingAccountId] = &shr.TradingAccount{
		AppId:  appName,
		Orders: make(map[string]struct{})}
	shr.Climu.Unlock()

	return reply(http.StatusOK, newTradingAccountId), nil
}
