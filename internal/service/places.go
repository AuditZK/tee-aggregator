package service

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/errsanitize"
	"github.com/trackrecord/enclave/internal/repository"
	"go.uber.org/zap"
)

// A place is one (exchange, label) the user has a connection under, in any
// state, or snapshots. The text of these refusals is the code clients match.
var (
	// ErrPlanPlacesExceeded refuses a new label once the plan's places are taken.
	ErrPlanPlacesExceeded = errors.New(errsanitize.CodePlanPlacesExceeded)
	// ErrLabelCaseVariant refuses a new label that differs from an existing one
	// of the same exchange only by case.
	ErrLabelCaseVariant = errors.New(errsanitize.CodeLabelCaseVariant)
	// ErrConnectionPaused refuses a label whose connection is paused.
	ErrConnectionPaused = errors.New(errsanitize.CodeConnectionPaused)
	// ErrStartMonthSettled refuses a history start month for a connection that
	// already exists: only its creation reads one.
	ErrStartMonthSettled = errors.New(errsanitize.CodeStartMonthSettled)
)

// PlaceRefusalCode returns the code of a refusal above, "" for any other error.
func PlaceRefusalCode(err error) string {
	for _, refusal := range []error{ErrPlanPlacesExceeded, ErrLabelCaseVariant, ErrConnectionPaused, ErrStartMonthSettled} {
		if errors.Is(err, refusal) {
			return refusal.Error()
		}
	}
	return ""
}

// ConnectionLabel is the label a connection is stored under: the caller's,
// trimmed, or the exchange's default when it gave none.
func ConnectionLabel(exchange, label string) string {
	if label = strings.TrimSpace(label); label != "" {
		return label
	}
	return normalizeExchange(exchange) + " account"
}

type placeKey struct{ exchange, label string }

func placeKeyOf(row repository.PlaceRow) placeKey {
	return placeKey{normalizeExchange(row.Exchange), strings.TrimSpace(row.Label)}
}

// sameLabelButCase also compares the key the exclusion goes by: lowering "İ"
// gives "i", which EqualFold keeps apart.
func sameLabelButCase(a, b placeKey) bool {
	return strings.EqualFold(a.label, b.label) ||
		snapshotConnectionKey(a.exchange, a.label) == snapshotConnectionKey(b.exchange, b.label)
}

// checkPlace refuses a connection under key given the user's places. A nil
// allowance is not counted against. An excluded connection takes no label that
// holds the days of a deleted one.
func checkPlace(rows []repository.PlaceRow, key placeKey, allowed *int, excluded bool) error {
	taken := map[placeKey]bool{}
	var active, paused, variant bool
	for _, row := range rows {
		k := placeKeyOf(row)
		taken[k] = true
		switch {
		case k == key:
			active = active || row.Active
			paused = paused || row.Paused
		case k.exchange == key.exchange && sameLabelButCase(k, key):
			variant = true
		}
	}
	switch {
	case paused && !active:
		return ErrConnectionPaused
	case excluded && !active && hasSnapshotsUnder(rows, key):
		return ErrLabelHoldsReportDays
	case taken[key]:
		return nil
	case variant:
		return ErrLabelCaseVariant
	case allowed != nil && len(taken) >= *allowed:
		return ErrPlanPlacesExceeded
	}
	return nil
}

// precheckPlace refuses before the broker is called; createInPlace checks
// again under the user's lock.
func (s *ConnectionService) precheckPlace(ctx context.Context, req *CreateConnectionRequest, exchange, label string) error {
	if req.Places == nil && s.logger != nil {
		s.logger.Info("token states no plan places; places not counted",
			zap.String("user_uid", req.UserUID),
			zap.String("exchange", exchange),
		)
	}
	rows, err := s.repo.PlaceRows(ctx, req.UserUID)
	if err != nil {
		return err
	}
	return checkPlace(rows, placeKey{exchange, label}, req.Places, req.ExcludeFromReport)
}

// createInPlace stores the connection if its place is still free. A label
// with snapshots keeps them apart: unless the new connection is proven to read
// the same account, nothing older than today may be imported under it.
func (s *ConnectionService) createInPlace(ctx context.Context, conn *repository.ExchangeConnection, req *CreateConnectionRequest, testConn connector.Connector, tested bool, pinned string) error {
	knownAccount, err := s.heldToLabelAccounts(ctx, testConn, tested, conn, pinned)
	if err != nil {
		return err
	}
	tracked := s.repo.HasLabelFloors(ctx)
	key := placeKey{conn.Exchange, conn.Label}
	_, keyed := s.identifiesAccount(ctx, testConn)
	pausedCounts := keyed || isOAuthExchange(conn.Exchange) || sharesCredentials(conn.Exchange)
	conn.BrokerAccounts = pinned
	today := calendarDay(time.Now().UTC())

	var floor time.Time
	err = s.repo.CreateInPlace(ctx, conn, func(rows []repository.PlaceRow, memory repository.LabelMemory) (repository.LabelMemory, error) {
		if err := checkPlace(rows, key, req.Places, conn.ExcludeFromReport); err != nil {
			return repository.LabelMemory{}, err
		}
		if accountTaken(rows, key, pinned, pausedCounts) {
			return repository.LabelMemory{}, ErrBrokerAccountMeasured
		}
		sameKey := memory.CredentialsHash != "" && memory.CredentialsHash == conn.CredentialsHash
		if known := memory.Accounts; known != "" && known != pinned {
			switch {
			case pinned != "":
				return repository.LabelMemory{}, ErrLabelHoldsOtherAccount
			case keyed && !sameKey:
				return repository.LabelMemory{}, ErrAccountUnread
			}
		}
		floor = memory.Floor
		sameAccount := knownAccount || sameKey
		if tracked && hasSnapshotsUnder(rows, key) && !sameAccount {
			floor = laterOf(floor, today)
		}
		return repository.LabelMemory{Floor: floor, CredentialsHash: conn.CredentialsHash}, nil
	})
	if err != nil {
		return err
	}
	if floor.Before(today) {
		return nil
	}
	if s.logger != nil {
		s.logger.Info("label connected again on an account not proven the same; no past day will be imported",
			zap.String("user_uid", conn.UserUID),
			zap.String("exchange", conn.Exchange),
			zap.String("label", conn.Label),
			zap.Time("floor", floor),
			zap.Bool("rebuild_dropped", req.RebuildHistory),
		)
	}
	req.RebuildHistory = false
	return nil
}

// accountTaken repeats the connect-time account check under the user's lock,
// as createInPlace does the label's: two connects at once both passed the
// first one.
func accountTaken(rows []repository.PlaceRow, key placeKey, pinned string, pausedCounts bool) bool {
	for _, row := range rows {
		k := placeKeyOf(row)
		if k.exchange == key.exchange && k != key && (row.Active || (row.Paused && pausedCounts)) && pinsOverlap(pinned, row.Accounts) {
			return true
		}
	}
	return false
}

func hasSnapshotsUnder(rows []repository.PlaceRow, key placeKey) bool {
	for _, row := range rows {
		if row.HasSnapshots && placeKeyOf(row) == key {
			return true
		}
	}
	return false
}

func (s *ConnectionService) newConnector(creds *connector.Credentials) (connector.Connector, error) {
	if s.connectorFor != nil {
		return s.connectorFor(creds)
	}
	return s.factory.Create(creds)
}
