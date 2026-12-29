package service

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/repository"
	"github.com/trackrecord/enclave/internal/signing"
)

// elapse moves a connection and its label's record back, as if that many days
// had gone by since it was created, the last read staying silence days ago.
func (h *dbHarness) elapse(t *testing.T, exchange, label string, days, silence int) {
	t.Helper()
	if _, err := h.pool.Exec(h.ctx, `UPDATE exchange_connections SET "createdAt" = "createdAt" - make_interval(days => $1) WHERE exchange = $2 AND label = $3`,
		days, exchange, label); err != nil {
		t.Fatal(err)
	}
	if _, err := h.pool.Exec(h.ctx, `UPDATE label_broker_accounts SET watched_since = watched_since - make_interval(days => $1),
		last_read_at = CASE WHEN last_read_at IS NOT NULL THEN now() - make_interval(days => $2) END WHERE exchange = $3 AND label = $4`, days, silence, exchange, label); err != nil {
		t.Fatal(err)
	}
}

// deleteFromSite does what the gateway does when a user deletes a connection:
// it leaves its portfolios, and an excluded one takes its days with it.
func (h *dbHarness) deleteFromSite(t *testing.T, exchange, label string, excluded bool) {
	t.Helper()
	h.remove(t, exchange, label)
	tables := []string{"sync_statuses"}
	if excluded {
		tables = append(tables, "snapshot_data")
	}
	for _, table := range tables {
		if _, err := h.pool.Exec(h.ctx, `DELETE FROM `+table+` WHERE exchange = $1 AND label = $2`, exchange, label); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := h.pool.Exec(h.ctx, `UPDATE portfolio_members SET removed_at = now() WHERE exchange = $1 AND label = $2 AND removed_at IS NULL`, exchange, label); err != nil {
		t.Fatal(err)
	}
}

func (h *dbHarness) signReport(t *testing.T) (*signing.SignedReport, error) {
	t.Helper()
	return h.signReportOf(t, nil)
}

// signReportOf signs the report of a portfolio, of every account when nil.
func (h *dbHarness) signReportOf(t *testing.T, portfolio *ReportPortfolio) (*signing.SignedReport, error) {
	t.Helper()
	excluded, err := h.connSvc.GetExcludedConnectionKeys(h.ctx, dbUser)
	if err != nil {
		t.Fatal(err)
	}
	svc := NewReportService(NewMetricsService(h.snaps), h.snaps, signing.MustNewReportSignerGenerate())
	svc.SetConnectionService(h.connSvc)
	today := startOfTodayUTC()
	return svc.GenerateReport(h.ctx, &GenerateReportRequest{
		UserUID: dbUser, StartDate: today.AddDate(0, 0, -90), EndDate: today, ExcludedExchanges: excluded, Portfolio: portfolio,
	})
}

const watchedDays = 40

func TestDBExcludedThenIncluded_IBKR(t *testing.T) {
	for _, tc := range []struct {
		name          string
		firstExcluded bool
		silence       int
		keepsFirstDay bool
	}{
		{"included, key replaced the next day", false, 1, true},
		{"excluded, included the next day", true, 1, false},
		{"excluded, included after 13 days", true, 13, false},
		{"excluded, included after 15 days", true, 15, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, acct := newConnectedStatementAccount(t)
			connect := func(excluded bool) {
				req := createRequest("ibkr", "main", 1)
				req.RebuildHistory, req.ExcludeFromReport = true, excluded
				if err := h.connSvc.Create(h.ctx, req); err != nil {
					t.Fatal(err)
				}
				h.plant(req.APIKey, req.APISecret, acct)
				if res := syncPaths[1].run(h, "ibkr", "main"); res.Error != "" || res.Skipped {
					t.Fatalf("sync: %+v", res)
				}
				h.waitBackfilled(t, "ibkr", "main")
				// The scripted account does not name itself as a real statement does.
				h.read(t, "main", "U0000001")
			}

			connect(tc.firstExcluded)
			if tc.firstExcluded {
				if r, err := h.signReport(t); err == nil {
					t.Fatalf("an excluded account reached a signed report: %d days", len(r.DailyReturns))
				}
			}
			h.elapse(t, "ibkr", "main", watchedDays, tc.silence)
			h.deleteFromSite(t, "ibkr", "main", tc.firstExcluded)
			connect(false)

			report, err := h.signReport(t)
			if err != nil {
				t.Fatal(err)
			}
			h.checkVerifiedFrom(t, report, tc.keepsFirstDay)
		})
	}
}

// Same path on venues whose history is rebuilt in the enclave (mt5) or by the
// external rebuilder (bybit), the rebuilt rows being stored directly.
func TestDBExcludedThenIncluded_KeyVenues(t *testing.T) {
	for _, tc := range []struct {
		exchange string
		external bool
	}{{"mt5", false}, {"bybit", true}} {
		t.Run(tc.exchange, func(t *testing.T) {
			h := placesHarness(t)
			acct := opens(accountA)
			acct.exchange = tc.exchange
			h.connSvc.connectorFor = func(*connector.Credentials) (connector.Connector, error) { return acct, nil }
			connect := func(excluded bool) {
				req := createRequest(tc.exchange, "main", 1)
				req.RebuildHistory, req.ExcludeFromReport = true, excluded
				if err := h.connSvc.Create(h.ctx, req); err != nil {
					t.Fatal(err)
				}
				h.plant(req.APIKey, req.APISecret, acct)
				if res := syncPaths[1].run(h, tc.exchange, "main"); !res.Success {
					t.Fatalf("sync: %+v", res)
				}
			}
			connect(true)
			h.elapse(t, tc.exchange, "main", watchedDays, 1)
			h.deleteFromSite(t, tc.exchange, "main", true)
			connect(false)

			today := startOfTodayUTC()
			for i := 60; i >= 0; i-- {
				if err := h.snaps.Upsert(h.ctx, &repository.Snapshot{
					UserUID: dbUser, Exchange: tc.exchange, Label: "main", Timestamp: today.AddDate(0, 0, -i),
					TotalEquity: 1000 + float64(60-i), RealizedBalance: 1000 + float64(60-i), FromExternalRebuilder: tc.external && i > 0,
				}); err != nil {
					t.Fatal(err)
				}
			}
			report, err := h.signReport(t)
			if err != nil {
				t.Fatal(err)
			}
			h.checkVerifiedFrom(t, report, false)
		})
	}
}

func (h *dbHarness) checkVerifiedFrom(t *testing.T, report *signing.SignedReport, keepsFirstDay bool) {
	t.Helper()
	reconnected := startOfTodayUTC()
	first := reconnected.AddDate(0, 0, -watchedDays)
	t.Logf("first connected %s, connected again %s, report %s to %s, signed verifiedFrom %q",
		first.Format(time.DateOnly), reconnected.Format(time.DateOnly), report.PeriodStart, report.PeriodEnd, report.VerifiedFrom)
	early := report.VerifiedFrom != "" && report.VerifiedFrom < reconnected.AddDate(0, 0, -5).Format(time.DateOnly)
	if early != keepsFirstDay {
		t.Errorf("signed verifiedFrom %q: kept the first connection's day = %v, want %v", report.VerifiedFrom, early, keepsFirstDay)
	}
}

// The way round: an account already in the record, connected again as excluded
// under its own name. Its past has to stay in the report.
func TestDBIncludedThenExcluded_PastStays(t *testing.T) {
	for how, refusal := range map[string]error{"deleted": ErrLabelHoldsReportDays, "paused": ErrConnectionPaused} {
		t.Run(how, func(t *testing.T) {
			h := placesHarness(t)
			acct := opens(accountA)
			h.connSvc.connectorFor = func(*connector.Credentials) (connector.Connector, error) { return acct, nil }
			connect := func(excluded bool) error {
				req := createRequest("bybit", "main", 1)
				req.ExcludeFromReport = excluded
				return h.connSvc.Create(h.ctx, req)
			}
			if err := connect(false); err != nil {
				t.Fatal(err)
			}
			today := startOfTodayUTC()
			for i := 30; i >= 0; i-- {
				h.storeDay(t, "bybit", "main", today.AddDate(0, 0, -i))
			}
			before, err := h.signReport(t)
			if err != nil {
				t.Fatal(err)
			}
			if how == "deleted" {
				h.deleteFromSite(t, "bybit", "main", false)
			} else {
				h.pause(t, "bybit", "main")
			}
			if err := connect(true); !errors.Is(err, refusal) {
				t.Errorf("connected again as excluded: error %v, want %v", err, refusal)
			}
			after, err := h.signReport(t)
			if err != nil {
				t.Fatalf("the record's %d signed days left the report: %v", len(before.DailyReturns), err)
			}
			if len(after.DailyReturns) != len(before.DailyReturns) {
				t.Errorf("%d signed days, want the %d there were", len(after.DailyReturns), len(before.DailyReturns))
			}
		})
	}
}

// An excluded account only paused, then connected again as included.
func TestDBExcludedPausedThenIncluded(t *testing.T) {
	h := placesHarness(t)
	acct := opens(accountA)
	acct.exchange = "mt5"
	h.connSvc.connectorFor = func(*connector.Credentials) (connector.Connector, error) { return acct, nil }
	connect := func(excluded bool) error {
		req := createRequest("mt5", "main", 1)
		req.ExcludeFromReport = excluded
		return h.connSvc.Create(h.ctx, req)
	}
	if err := connect(true); err != nil {
		t.Fatal(err)
	}
	today := startOfTodayUTC()
	for i := watchedDays; i >= 0; i-- {
		h.storeDay(t, "mt5", "main", today.AddDate(0, 0, -i))
	}
	h.elapse(t, "mt5", "main", watchedDays, 1)
	h.pause(t, "mt5", "main")
	if err := connect(false); !errors.Is(err, ErrConnectionPaused) {
		t.Errorf("connected again as included: error %v, want ErrConnectionPaused", err)
	}
	if report, err := h.signReport(t); err == nil {
		t.Errorf("a paused excluded account reached a signed report: %d days", len(report.DailyReturns))
	}
}

func (h *dbHarness) storeDays(t *testing.T, exchange, label string, back int) {
	t.Helper()
	for i := back; i >= 0; i-- {
		h.storeDay(t, exchange, label, startOfTodayUTC().AddDate(0, 0, -i))
	}
}

func (h *dbHarness) wantWatchedFrom(t *testing.T, exchange, label string, want time.Time) {
	t.Helper()
	days, err := h.connSvc.ConnectionDays(h.ctx, dbUser)
	if err != nil {
		t.Fatal(err)
	}
	if got := days[snapshotConnectionKey(exchange, label)]; !got.Equal(want) {
		t.Errorf("%s/%s watched from %s, want %s", exchange, label, got.Format(dateFormat), want.Format(dateFormat))
	}
}

func (h *dbHarness) wantSignedDays(t *testing.T, portfolio *ReportPortfolio, want int) {
	t.Helper()
	report, err := h.signReportOf(t, portfolio)
	if err != nil {
		t.Errorf("the record's %d signed days left the report: %v", want, err)
	} else if got := len(report.DailyReturns); got != want {
		t.Errorf("%d signed days, want the %d there were", got, want)
	}
}

func (h *dbHarness) signedDays(t *testing.T, portfolio *ReportPortfolio) int {
	t.Helper()
	report, err := h.signReportOf(t, portfolio)
	if err != nil {
		t.Fatal(err)
	}
	return len(report.DailyReturns)
}

// reconnectVenue is a venue that names the account it reads, by its key or by
// the tokens it was granted.
type reconnectVenue struct {
	exchange string
	open     func() connector.Connector
}

var reconnectVenues = []reconnectVenue{
	{"mt5", func() connector.Connector { return opens(accountA) }},
	{"ctrader", func() connector.Connector { return &grantingConnector{granted: []string{"111"}} }},
}

func (h *dbHarness) connectAt(v reconnectVenue, label string, excluded bool) error {
	h.connSvc.connectorFor = func(creds *connector.Credentials) (connector.Connector, error) {
		conn := v.open()
		if granted, ok := conn.(*grantingConnector); ok {
			granted.access, granted.refresh = creds.APIKey, creds.APISecret
		}
		return conn, nil
	}
	req := createRequest(v.exchange, label, 5)
	req.ExcludeFromReport = excluded
	return h.connSvc.Create(h.ctx, req)
}

func TestDBExcludedThenIncluded_StartsAgain(t *testing.T) {
	for _, v := range reconnectVenues {
		for _, tc := range []struct {
			name     string
			excluded int
			again    string
		}{
			{"once", 1, "main"},
			{"excluded twice", 2, "main"},
			{"padded name", 1, "  main "},
			{"another case", 1, "MAIN"},
		} {
			t.Run(v.exchange+"/"+tc.name, func(t *testing.T) {
				h := placesHarness(t)
				for range tc.excluded {
					if err := h.connectAt(v, "main", true); err != nil {
						t.Fatal(err)
					}
					h.storeDays(t, v.exchange, "main", watchedDays)
					h.elapse(t, v.exchange, "main", watchedDays, 1)
					h.deleteFromSite(t, v.exchange, "main", true)
				}
				if err := h.connectAt(v, tc.again, false); err != nil {
					t.Fatal(err)
				}
				label := ConnectionLabel(v.exchange, tc.again)
				h.wantWatchedFrom(t, v.exchange, label, startOfTodayUTC())
				h.storeDays(t, v.exchange, label, 60)
				report, err := h.signReport(t)
				if err != nil {
					t.Fatal(err)
				}
				h.checkVerifiedFrom(t, report, false)
			})
		}
	}
}

func TestDBIncludedThenExcluded_Refused(t *testing.T) {
	for _, v := range reconnectVenues {
		for _, tc := range []struct {
			name, first, again string
			want               error
		}{
			{"same name", "main", "main", ErrLabelHoldsReportDays},
			{"padded name", "main", "  main ", ErrLabelHoldsReportDays},
			{"another case", "main", "MAIN", ErrLabelCaseVariant},
			{"dotted capital, one name once lowered", "main", "ma\u0130n", ErrLabelCaseVariant},
			{"default name", "", v.exchange + " account", ErrLabelHoldsReportDays},
		} {
			t.Run(v.exchange+"/"+tc.name, func(t *testing.T) {
				h := placesHarness(t)
				label := ConnectionLabel(v.exchange, tc.first)
				if err := h.connectAt(v, tc.first, false); err != nil {
					t.Fatal(err)
				}
				h.storeDays(t, v.exchange, label, 30)
				signed := h.signedDays(t, nil)
				h.elapse(t, v.exchange, label, watchedDays, 1)
				h.deleteFromSite(t, v.exchange, label, false)

				if err := h.connectAt(v, tc.again, true); !errors.Is(err, tc.want) {
					t.Errorf("excluded under %q: error %v, want %v", tc.again, err, tc.want)
				}
				h.wantSignedDays(t, nil, signed)

				if err := h.connectAt(v, "set aside", true); err != nil {
					t.Errorf("excluded under a new name: %v", err)
				}
				h.storeDays(t, v.exchange, "set aside", 30)
				h.wantSignedDays(t, nil, signed)
				h.deleteFromSite(t, v.exchange, "set aside", true)

				if err := h.connectAt(v, label, false); err != nil {
					t.Fatalf("included again after the refusal: %v", err)
				}
				h.wantWatchedFrom(t, v.exchange, label, startOfTodayUTC().AddDate(0, 0, -watchedDays))
			})
		}
	}
}

// Every read of an excluded account, on a label an earlier version had dated.
func TestDBExcludedReadsLeaveTheLabelUndated(t *testing.T) {
	keyVenue := func(run func(h *dbHarness, exchange, label string) *SyncResult) func(*testing.T, *dbHarness) error {
		return func(t *testing.T, h *dbHarness) error {
			acct := opens(accountA)
			acct.exchange = "mt5"
			h.plant(dbKey, dbSecret, acct)
			if res := run(h, "mt5", "main"); !res.Success {
				t.Fatalf("sync: %+v", res)
			}
			return nil
		}
	}
	for _, tc := range []struct {
		name, exchange string
		unpinned       bool
		read           func(*testing.T, *dbHarness) error
	}{
		{"mt5, scheduled sync", "mt5", false, keyVenue(syncPaths[0].run)},
		{"mt5, manual sync", "mt5", false, keyVenue(syncPaths[1].run)},
		{"mt5, first read", "mt5", true, keyVenue(syncPaths[1].run)},
		{"ibkr, statement", "ibkr", false, func(_ *testing.T, h *dbHarness) error {
			return h.connSvc.GuardBrokerAccounts(h.ctx, dbUser, "ibkr", "main", []string{accountA}, false)
		}},
		{"ibkr, first statement", "ibkr", true, func(_ *testing.T, h *dbHarness) error {
			return h.connSvc.GuardBrokerAccounts(h.ctx, dbUser, "ibkr", "main", []string{accountA}, false)
		}},
		{"ibkr, credentials replaced", "ibkr", true, func(_ *testing.T, h *dbHarness) error {
			return h.replaceWith(&replacementStub{accounts: []string{accountA}})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newDBHarness(t)
			h.seedConnection(t, tc.exchange, "main", dbKey, dbSecret)
			conn := h.connection(t, tc.exchange, "main")
			pin := pinBrokerAccounts(dbUser, []string{accountA})
			if err := h.conns.RememberLabelAccounts(h.ctx, conn, pin); err != nil {
				t.Fatal(err)
			}
			if !tc.unpinned {
				if err := h.conns.SetBrokerAccounts(h.ctx, conn.ID, pin); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := h.pool.Exec(h.ctx, `UPDATE exchange_connections SET "excludeFromReport" = true`); err != nil {
				t.Fatal(err)
			}
			if err := tc.read(t, h); err != nil {
				t.Fatal(err)
			}
			var accounts string
			var since, lastRead *time.Time
			if err := h.pool.QueryRow(h.ctx, `SELECT accounts, watched_since, last_read_at FROM label_broker_accounts`).Scan(&accounts, &since, &lastRead); err != nil {
				t.Fatal(err)
			}
			if accounts != pin || since != nil || lastRead != nil {
				t.Errorf("pin kept %v, watched since %v, last read %v, want the pin alone", accounts == pin, since, lastRead)
			}
		})
	}
}

func TestDBPortfolioReport_ExclusionChanged(t *testing.T) {
	v := reconnectVenues[0]
	setup := func(t *testing.T) (*dbHarness, *PortfolioService) {
		h := placesHarness(t)
		h.seedConnection(t, "okx", "steady", "synthetic-key-steady", dbSecret)
		h.storeDays(t, "okx", "steady", 60)
		if _, err := h.pool.Exec(h.ctx, `UPDATE exchange_connections SET "createdAt" = "createdAt" - interval '60 days'`); err != nil {
			t.Fatal(err)
		}
		return h, NewPortfolioService(repository.NewPortfolioRepo(h.pool), h.connSvc)
	}
	both := []repository.ConnectionRef{{Exchange: "okx", Label: "steady"}, {Exchange: v.exchange, Label: "main"}}

	t.Run("excluded then included", func(t *testing.T) {
		h, portfolios := setup(t)
		if err := h.connectAt(v, "main", true); err != nil {
			t.Fatal(err)
		}
		if _, err := portfolios.Create(h.ctx, dbUser, "Book", both); !errors.Is(err, ErrPortfolioConnectionRefused) {
			t.Errorf("an excluded account joined a portfolio: %v", err)
		}
		h.elapse(t, v.exchange, "main", watchedDays, 1)
		h.deleteFromSite(t, v.exchange, "main", true)
		if err := h.connectAt(v, "main", false); err != nil {
			t.Fatal(err)
		}
		h.storeDays(t, v.exchange, "main", 60)
		book, err := portfolios.Create(h.ctx, dbUser, "Book", both)
		if err != nil {
			t.Fatal(err)
		}
		scope, err := portfolios.ForReport(h.ctx, dbUser, book.ID)
		if err != nil {
			t.Fatal(err)
		}
		report, err := h.signReportOf(t, scope)
		if err != nil {
			t.Fatal(err)
		}
		h.checkVerifiedFrom(t, report, false)
	})

	t.Run("included then excluded", func(t *testing.T) {
		h, portfolios := setup(t)
		if err := h.connectAt(v, "main", false); err != nil {
			t.Fatal(err)
		}
		h.storeDays(t, v.exchange, "main", 30)
		book, err := portfolios.Create(h.ctx, dbUser, "Main only", both[1:])
		if err != nil {
			t.Fatal(err)
		}
		h.deleteFromSite(t, v.exchange, "main", false)
		scope, err := portfolios.ForReport(h.ctx, dbUser, book.ID)
		if err != nil {
			t.Fatal(err)
		}
		signed := h.signedDays(t, scope)
		if err := h.connectAt(v, "main", true); !errors.Is(err, ErrLabelHoldsReportDays) {
			t.Errorf("connected again as excluded: error %v, want ErrLabelHoldsReportDays", err)
		}
		h.wantSignedDays(t, scope, signed)
	})
}

// connectTogether connects one name at the same moment, one caller for each
// exclusion asked, and returns their errors in that order.
func (h *dbHarness) connectTogether(excluded []bool) []error {
	h.connSvc.connectorFor = func(*connector.Credentials) (connector.Connector, error) { return opens(accountA), nil }
	errs := make([]error, len(excluded))
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range excluded {
		wg.Go(func() {
			req := createRequest("mt5", "main", 5)
			req.ExcludeFromReport = excluded[i]
			<-start
			errs[i] = h.connSvc.Create(h.ctx, req)
		})
	}
	close(start)
	wg.Wait()
	return errs
}

func TestDBConnectedTogether(t *testing.T) {
	allExcluded := []bool{true, true, true, true}
	mixed := []bool{true, false, true, false, true, false, true, false}
	v := reconnectVenues[0]

	t.Run("name with days", func(t *testing.T) {
		h := placesHarness(t)
		if err := h.connectAt(v, "main", false); err != nil {
			t.Fatal(err)
		}
		h.storeDays(t, v.exchange, "main", 30)
		signed := h.signedDays(t, nil)
		h.elapse(t, v.exchange, "main", watchedDays, 1)
		h.deleteFromSite(t, v.exchange, "main", false)

		for i, err := range h.connectTogether(allExcluded) {
			if !errors.Is(err, ErrLabelHoldsReportDays) {
				t.Errorf("excluded caller %d: error %v, want ErrLabelHoldsReportDays", i, err)
			}
		}
		h.wantSignedDays(t, nil, signed)

		for i, err := range h.connectTogether(mixed) {
			if mixed[i] && !errors.Is(err, ErrLabelHoldsReportDays) && !errors.Is(err, ErrConnectionAlreadyExists) {
				t.Errorf("excluded caller %d among included ones: error %v", i, err)
			}
		}
		if n := h.rowCount(t); n != 1 {
			t.Errorf("%d connections, want 1", n)
		}
		h.wantSignedDays(t, nil, signed)
		h.wantWatchedFrom(t, v.exchange, "main", startOfTodayUTC().AddDate(0, 0, -watchedDays))
	})

	for name, exclusions := range map[string][]bool{"new name, all excluded": allExcluded, "new name, mixed": mixed} {
		t.Run(name, func(t *testing.T) {
			h := placesHarness(t)
			created := -1
			for i, err := range h.connectTogether(exclusions) {
				switch {
				case err == nil && created >= 0:
					t.Errorf("callers %d and %d both created the connection", created, i)
				case err == nil:
					created = i
				case !errors.Is(err, ErrConnectionAlreadyExists):
					t.Errorf("caller %d: error %v", i, err)
				}
			}
			if created < 0 || h.rowCount(t) != 1 {
				t.Fatalf("created by caller %d, %d connections", created, h.rowCount(t))
			}
			var excluded, dated bool
			if err := h.pool.QueryRow(h.ctx, `SELECT c."excludeFromReport", l.watched_since IS NOT NULL
				FROM exchange_connections c JOIN label_broker_accounts l ON l.label = c.label`).Scan(&excluded, &dated); err != nil {
				t.Fatal(err)
			}
			if excluded != exclusions[created] || dated == excluded {
				t.Errorf("caller %d created it: excluded %v, dated %v", created, excluded, dated)
			}
		})
	}
}

// The days land under the name while the excluded connect waits for its broker.
func TestDBExcludedConnect_DaysWrittenMeanwhile(t *testing.T) {
	h := placesHarness(t)
	signed := 0
	h.connectVia(func() error {
		if err := h.connectAt(reconnectVenues[0], "main", false); err != nil {
			t.Fatal(err)
		}
		h.storeDays(t, "mt5", "main", 30)
		signed = h.signedDays(t, nil)
		h.deleteFromSite(t, "mt5", "main", false)
		return nil
	})
	req := createRequest("mt5", "main", 5)
	req.APIKey, req.ExcludeFromReport = "synthetic-key-slow", true
	if err := h.connSvc.Create(h.ctx, req); !errors.Is(err, ErrLabelHoldsReportDays) {
		t.Errorf("error %v, want ErrLabelHoldsReportDays", err)
	}
	if n := h.rowCount(t); n != 0 {
		t.Errorf("%d connections stored by a refused connect", n)
	}
	h.wantSignedDays(t, nil, signed)
}

func TestDBExcludedConnect_RefusedBeforeTheBrokerIsCalled(t *testing.T) {
	h := placesHarness(t)
	h.storeDays(t, "mt5", "main", 30)
	calls := h.connectVia(nil)
	req := createRequest("mt5", "main", 5)
	req.ExcludeFromReport = true
	if err := h.connSvc.Create(h.ctx, req); !errors.Is(err, ErrLabelHoldsReportDays) {
		t.Errorf("error %v, want ErrLabelHoldsReportDays", err)
	}
	if n := calls.Load(); n != 0 {
		t.Errorf("the broker was called %d times", n)
	}
}
