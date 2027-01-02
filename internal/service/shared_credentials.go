package service

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/repository"
	"go.uber.org/zap"
)

// CreatedConnection is one connection made by a request for every account.
type CreatedConnection struct {
	Label            string
	RebuildRequested bool
}

// triedConnector is a connector whose credentials were just tried.
type triedConnector struct {
	conn connector.Connector
	err  error
}

// sharesCredentials reports whether several connections of a user may hold the
// same credentials on an exchange, one per account they read.
func sharesCredentials(exchange string) bool {
	return normalizeExchange(exchange) == "ibkr"
}

// connectEveryAccount creates one connection per account the credentials read,
// largest first, within the user's places. Anything it cannot split is left to
// createOne: an existing label, one place, a broker that did not answer.
func (s *ConnectionService) connectEveryAccount(ctx context.Context, req *CreateConnectionRequest) error {
	exchange, label := normalizeExchange(req.Exchange), ConnectionLabel(req.Exchange, req.Label)
	single := func(tested *triedConnector) error {
		err := s.createOne(ctx, req, tested)
		if errors.Is(err, ErrConnectionAlreadyExists) {
			s.nameExisting(ctx, req, exchange, []string{label})
		}
		if err != nil {
			return err
		}
		req.Created = []CreatedConnection{{Label: label, RebuildRequested: req.RebuildHistory}}
		return nil
	}
	if !sharesCredentials(exchange) || req.Places == nil || !s.repo.HasBrokerAccountsCol(ctx) {
		return single(nil)
	}
	if _, err := s.repo.GetByUserExchangeLabel(ctx, req.UserUID, exchange, label); err == nil {
		return single(nil)
	} else if !errors.Is(err, repository.ErrNotFound) {
		return fmt.Errorf("check existing connection: %w", err)
	}
	refusal := s.precheckPlace(ctx, req, exchange, label)
	returning := errors.Is(refusal, ErrPlanPlacesExceeded)
	if returning {
		held, err := s.holdsDeletedPlace(ctx, req.UserUID, exchange)
		if err != nil {
			return err
		}
		if !held {
			return refusal
		}
	} else if refusal != nil {
		return refusal
	} else if *req.Places < 2 {
		return single(nil)
	}
	conn, err := s.connectorOf(req, exchange)
	if err != nil {
		return err
	}
	sharer, ok := conn.(connector.AccountSharer)
	if !ok {
		return single(nil)
	}
	s.holdToAccount(conn, req.UserUID, exchange, label)
	tested := &triedConnector{conn: conn, err: conn.TestConnection(ctx)}
	if tested.err != nil {
		if returning {
			if fatal := reauthValidationOutcome(tested.err); fatal != nil {
				return fatal
			}
			return fmt.Errorf("%w: %w", ErrAccountsUnverified, tested.err)
		}
		return single(tested)
	}
	known, err := s.holdersAreKnown(ctx, req, exchange)
	if err != nil {
		return err
	}
	if !known {
		return single(tested)
	}
	plan, left, err := s.planAccounts(ctx, req, exchange, label, sharer.StatementAccounts(), false)
	if err != nil {
		return err
	}
	if len(plan) == 0 {
		if left {
			return ErrPlanPlacesExceeded
		}
		return single(tested)
	}
	return s.createPlanned(ctx, req, exchange, plan)
}

// nameExisting lists the connections an already-exists answer stands on, for a
// caller whose first request was made and whose answer was lost.
func (s *ConnectionService) nameExisting(ctx context.Context, req *CreateConnectionRequest, exchange string, labels []string) {
	slices.Sort(labels)
	for _, label := range labels {
		row, err := s.repo.GetByUserExchangeLabel(ctx, req.UserUID, exchange, label)
		if err != nil {
			continue
		}
		rebuild, err := s.repo.RebuildRequested(ctx, row.ID)
		if err != nil {
			continue
		}
		req.Created = append(req.Created, CreatedConnection{Label: label, RebuildRequested: rebuild})
	}
}

// holdsDeletedPlace reports whether a deleted connection of the exchange still
// has its place: its account may come back under it on a full plan.
func (s *ConnectionService) holdsDeletedPlace(ctx context.Context, userUID, exchange string) (bool, error) {
	rows, err := s.repo.PlaceRows(ctx, userUID)
	if err != nil {
		return false, err
	}
	connected := map[placeKey]bool{}
	for _, row := range rows {
		key := placeKeyOf(row)
		connected[key] = connected[key] || row.Active || row.Paused
	}
	for key, present := range connected {
		if key.exchange == exchange && !present {
			return true, nil
		}
	}
	return false, nil
}

// ConnectRemainingAccounts creates a connection for each account the
// credentials of an existing one read and that none measures yet, within the
// user's places. The new ones take its history and report choices.
func (s *ConnectionService) ConnectRemainingAccounts(ctx context.Context, userUID, exchange, label string, places *int) ([]CreatedConnection, error) {
	if s.repo == nil || s.encryption == nil {
		return nil, fmt.Errorf("connection service not configured")
	}
	exchange, label = normalizeExchange(exchange), ConnectionLabel(exchange, label)
	if !sharesCredentials(exchange) || !s.repo.HasBrokerAccountsCol(ctx) {
		return nil, fmt.Errorf("list accounts of %s: unsupported exchange", exchange)
	}
	if places == nil {
		return nil, ErrPlanPlacesExceeded
	}
	row, err := s.repo.GetByUserExchangeLabel(ctx, userUID, exchange, label)
	if err != nil {
		return nil, fmt.Errorf("look up connection: %w", err)
	}
	if !isRequestedRow(row, userUID, exchange) {
		return nil, errOtherConnectionRow
	}
	creds, err := s.openConnection(ctx, row)
	if err != nil {
		return nil, fmt.Errorf("open credentials: %w", err)
	}
	rebuild, err := s.repo.RebuildRequested(ctx, row.ID)
	if err != nil {
		return nil, err
	}
	req := &CreateConnectionRequest{
		UserUID: userUID, Exchange: exchange, Label: label,
		APIKey: creds.APIKey, APISecret: creds.APISecret, Passphrase: creds.Passphrase,
		ExcludeFromReport: row.ExcludeFromReport, RebuildHistory: rebuild, Places: places,
	}
	if rebuild && row.RebuildFrom != nil {
		req.RebuildFrom = *row.RebuildFrom
	}
	conn, err := s.connectorOf(req, exchange)
	if err != nil {
		return nil, err
	}
	sharer, ok := conn.(connector.AccountSharer)
	if !ok {
		return nil, fmt.Errorf("list accounts of %s: unsupported exchange", exchange)
	}
	s.holdToAccount(conn, userUID, exchange, label)
	if err := conn.TestConnection(ctx); err != nil {
		if fatal := reauthValidationOutcome(err); fatal != nil {
			return nil, fatal
		}
		return nil, fmt.Errorf("%w: %w", ErrAccountsUnverified, err)
	}
	if known, err := s.holdersAreKnown(ctx, req, exchange); err != nil {
		return nil, err
	} else if !known {
		return nil, ErrAccountsUnverified
	}
	plan, left, err := s.planAccounts(ctx, req, exchange, label, sharer.StatementAccounts(), true)
	if err != nil {
		return nil, err
	}
	if len(plan) == 0 {
		if left {
			return nil, ErrPlanPlacesExceeded
		}
		return nil, nil
	}
	err = s.createPlanned(ctx, req, exchange, plan)
	return req.Created, err
}

func (s *ConnectionService) connectorOf(req *CreateConnectionRequest, exchange string) (connector.Connector, error) {
	conn, err := s.newConnector(&connector.Credentials{
		Exchange:   exchange,
		APIKey:     req.APIKey,
		APISecret:  req.APISecret,
		Passphrase: req.Passphrase,
	})
	if err != nil {
		return nil, fmt.Errorf("create connector: %w", err)
	}
	return conn, nil
}

// holdersAreKnown reports whether every active connection on these credentials
// has its account recorded. One that does not may measure any of them.
func (s *ConnectionService) holdersAreKnown(ctx context.Context, req *CreateConnectionRequest, exchange string) (bool, error) {
	return s.credentialsHoldersKnown(ctx, req.UserUID, exchange, hashCredentials(req.APIKey, req.APISecret, req.Passphrase))
}

func (s *ConnectionService) credentialsHoldersKnown(ctx context.Context, userUID, exchange, hash string) (bool, error) {
	holders, err := s.repo.ListByCredentialsHash(ctx, userUID, exchange, hash)
	if err != nil {
		return false, err
	}
	return !slices.ContainsFunc(holders, func(c *repository.ExchangeConnection) bool {
		return c.IsActive && c.BrokerAccounts == ""
	}), nil
}

type plannedAccount struct {
	account string
	label   string
}

// planAccounts picks the accounts to connect and their labels, and reports
// whether some are left for want of a place. Accounts another connection
// measures, paused or not, and empty ones are not candidates. A deleted
// connection's account comes back under its label, which still has its place.
func (s *ConnectionService) planAccounts(ctx context.Context, req *CreateConnectionRequest, exchange, typed string, accounts []connector.StatementAccount, adding bool) (plan []plannedAccount, left bool, err error) {
	rows, err := s.repo.PlaceRows(ctx, req.UserUID)
	if err != nil {
		return nil, false, err
	}
	remembered, err := s.repo.LabelAccountsByUser(ctx, req.UserUID, exchange)
	if err != nil {
		return nil, false, err
	}
	taken, connected, live := map[placeKey]bool{}, map[placeKey]bool{}, map[placeKey]bool{}
	var measured []repository.PlaceRow
	for _, row := range rows {
		key := placeKeyOf(row)
		taken[key] = true
		if row.Active {
			live[key] = true
		}
		if key.exchange == exchange && (row.Active || row.Paused) {
			connected[key] = true
			measured = append(measured, row)
		}
	}
	formerLabel := func(pin string) string {
		if !adding && remembered[typed] == pin {
			return typed
		}
		found := ""
		for label, known := range remembered {
			key := placeKey{exchange, label}
			if known == pin && taken[key] && !connected[key] && !(req.ExcludeFromReport && hasSnapshotsUnder(rows, key)) && (found == "" || label < found) {
				found = label
			}
		}
		return found
	}

	type candidate struct {
		id, pin, label, alias string
		equity                float64
	}
	var candidates []candidate
	var active []string
	paused := false
	for _, a := range accounts {
		pin := pinBrokerAccounts(req.UserUID, a.IDs)
		if n := slices.IndexFunc(measured, func(r repository.PlaceRow) bool { return pinsOverlap(pin, r.Accounts) }); n >= 0 {
			if measured[n].Active {
				active = append(active, strings.TrimSpace(measured[n].Label))
			} else {
				paused = true
			}
			continue
		}
		c := candidate{id: a.IDs[0], pin: pin, label: formerLabel(pin), alias: accountLabel(a.Alias, accounts), equity: a.Equity}
		if c.equity > 0 || (c.label == typed && !adding) {
			candidates = append(candidates, c)
		}
	}
	if !adding && len(candidates) == 0 {
		switch {
		case len(active) > 0:
			s.nameExisting(ctx, req, exchange, active)
			return nil, false, fmt.Errorf("%w: every account of these credentials has its connection", ErrConnectionAlreadyExists)
		case paused:
			return nil, false, ErrConnectionPaused
		}
	}
	isTyped := func(c candidate) bool { return !adding && c.label == typed }
	if !adding && remembered[typed] != "" && !slices.ContainsFunc(candidates, isTyped) {
		return nil, false, nil
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		if a, b := isTyped(candidates[i]), isTyped(candidates[j]); a != b {
			return a
		}
		return candidates[i].equity > candidates[j].equity
	})
	if !adding && len(candidates) > 0 && candidates[0].label == "" && taken[placeKey{exchange, typed}] {
		candidates[0].label = typed
	}

	// A plan below the places already taken runs no more accounts than it holds.
	free, idle := *req.Places-len(taken), *req.Places-len(live)
	kept := candidates[:0]
	for _, c := range candidates {
		if idle <= 0 {
			left = true
			break
		}
		if c.label == "" || !taken[placeKey{exchange, c.label}] {
			if free <= 0 {
				left = true
				continue
			}
			free--
		}
		idle--
		kept = append(kept, c)
	}
	if len(kept) == 1 && kept[0].label == "" && !adding {
		kept[0].label = typed
	}

	used := make([]placeKey, 0, len(taken)+len(kept))
	for key := range taken {
		if key.exchange == exchange {
			used = append(used, key)
		}
	}
	for _, c := range kept {
		if c.label != "" {
			used = append(used, placeKey{exchange, c.label})
		}
	}
	for _, c := range kept {
		if c.label == "" {
			base := c.alias
			if base == "" {
				base = typed
			}
			// A name remembered of another account would be refused.
			others := slices.Clone(used)
			for label, known := range remembered {
				if known != c.pin {
					others = append(others, placeKey{exchange, label})
				}
			}
			c.label = freeLabel(exchange, base, others)
			used = append(used, placeKey{exchange, c.label})
		}
		plan = append(plan, plannedAccount{account: c.id, label: c.label})
	}
	return plan, left, nil
}

// createPlanned connects each planned account. Only the first one's refusal is
// the request's: the others can be added later from the connection it made.
func (s *ConnectionService) createPlanned(ctx context.Context, req *CreateConnectionRequest, exchange string, plan []plannedAccount) error {
	for n, p := range plan {
		one := *req
		one.Label, one.AllAccounts, one.Created, one.sharedCredentials = p.label, false, nil, true
		err := s.createAccount(ctx, &one, exchange, p.account)
		if err != nil {
			if n == 0 {
				return err
			}
			if s.logger != nil {
				s.logger.Warn("account of shared credentials not connected",
					zap.String("user_uid", req.UserUID),
					zap.String("exchange", exchange),
					zap.String("label", p.label),
					zap.Error(err),
				)
			}
			continue
		}
		if n == 0 {
			req.RebuildHistory = one.RebuildHistory
		}
		req.Created = append(req.Created, CreatedConnection{Label: p.label, RebuildRequested: one.RebuildHistory})
	}
	return nil
}

func (s *ConnectionService) createAccount(ctx context.Context, req *CreateConnectionRequest, exchange, account string) error {
	conn, err := s.connectorOf(req, exchange)
	if err != nil {
		return err
	}
	sharer, ok := conn.(connector.AccountSharer)
	if !ok {
		return fmt.Errorf("read one account of %s: unsupported connector", exchange)
	}
	sharer.SetAccountChooser(func([]string) (string, error) { return account, nil })
	sharer.SetMeasuredElsewhere(func(string) (bool, error) { return true, nil })
	if err := conn.TestConnection(ctx); err != nil {
		return err
	}
	if !slices.Contains(sharer.MeasuredAccounts(), account) {
		return ErrAccountsUnverified
	}
	return s.createOne(ctx, req, &triedConnector{conn: conn})
}

// refuseDuplicateCredentials refuses credentials an active connection already
// holds: both would sync the same account, and the report would sum it twice.
// Shared ones are told apart by their pinned account instead.
func (s *ConnectionService) refuseDuplicateCredentials(ctx context.Context, req *CreateConnectionRequest, hash string) error {
	if req.sharedCredentials {
		return nil
	}
	dup, err := s.repo.ExistsActiveByCredentialsHash(ctx, req.UserUID, hash)
	if err != nil {
		return fmt.Errorf("check duplicate credentials: %w", err)
	}
	if dup {
		return fmt.Errorf("%w: these exact credentials are already connected under another label", ErrConnectionAlreadyExists)
	}
	return nil
}

// measuredElsewhere reports whether a connection of the user other than label,
// paused or not, measures account.
func (s *ConnectionService) measuredElsewhere(ctx context.Context, userUID, exchange, label, account string) (bool, error) {
	if s.repo == nil {
		return false, nil
	}
	others, err := s.repo.BrokerAccountsByUser(ctx, userUID, exchange, true)
	if err != nil {
		return false, fmt.Errorf("%w: read other accounts: %w", connector.ErrTransient, err)
	}
	pin := pinBrokerAccounts(userUID, []string{account})
	for other, theirs := range others {
		if other != strings.TrimSpace(label) && pinsOverlap(pin, theirs) {
			return true, nil
		}
	}
	return false, nil
}

// shareReplacedCredentials gives the credentials just stored on a connection to
// the ones that held the same former credentials, when the new ones read their
// account too: renewing a token once renews it for all of them.
func (s *ConnectionService) shareReplacedCredentials(ctx context.Context, existing *repository.ExchangeConnection, req *CreateConnectionRequest, formerHash, newHash string, accounts []connector.StatementAccount) {
	if formerHash == "" || formerHash == newHash {
		return
	}
	siblings, err := s.repo.ListByCredentialsHash(ctx, existing.UserUID, existing.Exchange, formerHash)
	if err != nil {
		s.warnSibling(existing, err)
		return
	}
	read := map[string]bool{}
	for _, a := range accounts {
		read[pinBrokerAccounts(existing.UserUID, a.IDs)] = true
	}
	for _, sibling := range siblings {
		if sibling.ID == existing.ID || !read[sibling.BrokerAccounts] {
			continue
		}
		bound, err := s.bindCredentials(sibling, req.APIKey, req.APISecret, req.Passphrase)
		if err == nil {
			err = s.repo.ReplaceCredentials(ctx, sibling.ID, bound, newHash)
		}
		if err != nil {
			s.warnSibling(sibling, err)
			continue
		}
		s.rememberCredentials(ctx, sibling, sibling.Exchange, newHash)
		if sibling.IsActive {
			s.dispatchReconnectHook(sibling)
		}
	}
}

func (s *ConnectionService) warnSibling(conn *repository.ExchangeConnection, err error) {
	if s.logger == nil {
		return
	}
	s.logger.Warn("replaced credentials not shared",
		zap.String("user_uid", conn.UserUID),
		zap.String("exchange", conn.Exchange),
		zap.String("label", conn.Label),
		zap.Error(err),
	)
}

const maxSharedLabelLen = 90

var brokerAccountID = regexp.MustCompile(`(?i)\b[a-z]{1,3}\d{5,}[a-z]?\b`)

// accountLabel is a broker alias as a connection label, "" when it holds none
// or names an account id, which must not leave the enclave.
func accountLabel(alias string, accounts []connector.StatementAccount) string {
	if brokerAccountID.MatchString(alias) {
		return ""
	}
	digits := digitsOf(alias)
	for _, a := range accounts {
		for _, id := range a.IDs {
			if number := digitsOf(id); len(number) >= 5 && strings.Contains(digits, number) {
				return ""
			}
		}
	}
	label := strings.Join(strings.Fields(strings.Map(func(r rune) rune {
		if r == '/' || r == '\\' || !unicode.IsPrint(r) {
			return ' '
		}
		return r
	}, alias)), " ")
	return cutLabel(label)
}

func digitsOf(s string) string {
	return strings.Map(func(r rune) rune {
		if r < '0' || r > '9' {
			return -1
		}
		return r
	}, s)
}

func cutLabel(label string) string {
	if len(label) <= maxSharedLabelLen {
		return label
	}
	cut := maxSharedLabelLen
	for !utf8.RuneStart(label[cut]) {
		cut--
	}
	return strings.TrimSpace(label[:cut])
}

// freeLabel is base, or base followed by the first number no label of the user
// carries.
func freeLabel(exchange, base string, used []placeKey) string {
	label := base
	for n := 2; slices.ContainsFunc(used, func(k placeKey) bool { return sameLabelButCase(k, placeKey{exchange, label}) }); n++ {
		label = cutLabel(base) + " " + strconv.Itoa(n)
	}
	return label
}
