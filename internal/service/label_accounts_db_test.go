package service

import (
	"errors"
	"testing"
)

func (h *dbHarness) dropConnection(t *testing.T, label string) {
	t.Helper()
	conn := h.connection(t, "ibkr", label)
	if _, err := h.pool.Exec(h.ctx, `DELETE FROM exchange_connections WHERE id = $1`, conn.ID); err != nil {
		t.Fatalf("delete connection %s: %v", label, err)
	}
}

func (h *dbHarness) atConnect(label string, accounts ...string) (string, error) {
	return h.connSvc.brokerAccountsAtConnect(h.ctx, &scopedStub{accounts: accounts}, dbUser, "ibkr", label, "")
}

// The gateway deletes the row of a removed connection and keeps its
// snapshots: the label must still answer for the account they were read on.
func TestDBLabelAccounts_DeletedConnectionKeepsTheLabelOnItsAccount(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "ibkr", "main", dbKey, dbSecret)
	if err := h.connSvc.GuardBrokerAccounts(h.ctx, dbUser, "ibkr", "main", []string{"U0000001"}, false); err != nil {
		t.Fatalf("pin: %v", err)
	}
	h.dropConnection(t, "main")

	if _, err := h.atConnect("main", "U0000002"); !errors.Is(err, ErrLabelHoldsOtherAccount) {
		t.Fatalf("another account under the label: error %v, want ErrLabelHoldsOtherAccount", err)
	}
	if _, err := h.atConnect(" main ", "U0000002"); !errors.Is(err, ErrLabelHoldsOtherAccount) {
		t.Fatalf("padded label: error %v, want ErrLabelHoldsOtherAccount", err)
	}
	if _, err := h.atConnect("main", "U0000001", "U0000001F"); !errors.Is(err, ErrLabelHoldsOtherAccount) {
		t.Fatalf("a wider account set under the label: error %v, want ErrLabelHoldsOtherAccount", err)
	}
	pinned, err := h.atConnect("main", "u0000001")
	if err != nil || pinned == "" {
		t.Fatalf("the same account under a new key: pin %q, error %v", pinned, err)
	}
	if pinned, err := h.atConnect("other", "U0000002"); err != nil || pinned == "" {
		t.Fatalf("the other account under a free label: pin %q, error %v", pinned, err)
	}
}

// A connection whose test read no statement is created unpinned: its first
// statement meets the same record.
func TestDBLabelAccounts_FirstStatementOfAnUnpinnedConnection(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "ibkr", "main", dbKey, dbSecret)
	guard := func(accounts ...string) error {
		return h.connSvc.GuardBrokerAccounts(h.ctx, dbUser, "ibkr", "main", accounts, false)
	}
	if err := guard("U0000001"); err != nil {
		t.Fatalf("pin: %v", err)
	}
	h.dropConnection(t, "main")
	h.seedConnection(t, "ibkr", "main", dbKey, dbSecret)

	if err := guard("U0000002"); !errors.Is(err, ErrLabelHoldsOtherAccount) {
		t.Fatalf("first statement on another account: error %v, want ErrLabelHoldsOtherAccount", err)
	}
	if got := h.pinnedOf(t, "main"); got != "" {
		t.Fatalf("pin = %q after a refused statement, want none", got)
	}
	if err := guard("U0000001"); err != nil {
		t.Fatalf("first statement on the label's account: %v", err)
	}
	if got := h.pinnedOf(t, "main"); got != pinBrokerAccounts(dbUser, []string{"U0000001"}) {
		t.Fatalf("pin = %q, want the label's account", got)
	}
}

// A connection pinned before the record existed writes it on its next
// statement, without a seeding step.
func TestDBLabelAccounts_PinnedConnectionRecordsItsLabel(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "ibkr", "main", dbKey, dbSecret)
	conn := h.connection(t, "ibkr", "main")
	pin := pinBrokerAccounts(dbUser, []string{"U0000001"})
	if err := h.conns.SetBrokerAccounts(h.ctx, conn.ID, pin); err != nil {
		t.Fatalf("pin: %v", err)
	}
	if known, err := h.conns.LabelAccounts(h.ctx, dbUser, "ibkr", "main"); err != nil || known != "" {
		t.Fatalf("record %q, error %v before any statement", known, err)
	}
	if err := h.connSvc.GuardBrokerAccounts(h.ctx, dbUser, "ibkr", "main", []string{"U0000001"}, true); err != nil {
		t.Fatalf("past statement: %v", err)
	}
	if known, _ := h.conns.LabelAccounts(h.ctx, dbUser, "ibkr", "main"); known != "" {
		t.Fatalf("record %q after a past statement, want none", known)
	}
	if err := h.connSvc.GuardBrokerAccounts(h.ctx, dbUser, "ibkr", "main", []string{"U0000001"}, false); err != nil {
		t.Fatalf("statement: %v", err)
	}
	if known, err := h.conns.LabelAccounts(h.ctx, dbUser, "IBKR", " main "); err != nil || known != pin {
		t.Fatalf("record %q, error %v, want the pin", known, err)
	}
}

// The operator's unpin clears the record with the pin, and the repin writes
// the new account set under the label.
func TestDBLabelAccounts_UnpinMovesTheLabelToTheNewAccountSet(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "ibkr", "main", dbKey, dbSecret)
	guard := func(accounts ...string) error {
		return h.connSvc.GuardBrokerAccounts(h.ctx, dbUser, "ibkr", "main", accounts, false)
	}
	if err := guard("U0000001"); err != nil {
		t.Fatalf("pin: %v", err)
	}
	if err := h.sync.UnpinBrokerAccounts(h.ctx, dbUser, "ibkr", "main"); err != nil {
		t.Fatalf("unpin: %v", err)
	}
	if err := guard("U0000001", "U0000001F"); err != nil {
		t.Fatalf("repin with the segment: %v", err)
	}
	h.dropConnection(t, "main")
	if _, err := h.atConnect("main", "U0000001"); !errors.Is(err, ErrLabelHoldsOtherAccount) {
		t.Fatalf("the old set after the switch: error %v, want ErrLabelHoldsOtherAccount", err)
	}
	if pinned, err := h.atConnect("main", "U0000001F", "U0000001"); err != nil || pinned == "" {
		t.Fatalf("the new set: pin %q, error %v", pinned, err)
	}
}

// Erasing the user leaves no fingerprint behind.
func TestDBLabelAccounts_ErasedWithTheUser(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "ibkr", "main", dbKey, dbSecret)
	if err := h.connSvc.GuardBrokerAccounts(h.ctx, dbUser, "ibkr", "main", []string{"U0000001"}, false); err != nil {
		t.Fatalf("pin: %v", err)
	}
	if _, err := h.pool.Exec(h.ctx, `DELETE FROM users WHERE uid = $1`, dbUser); err != nil {
		t.Fatalf("erase user: %v", err)
	}
	var rows int
	if err := h.pool.QueryRow(h.ctx, `SELECT count(*) FROM label_broker_accounts`).Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("rows = %d, error %v, want none", rows, err)
	}
}

// Without the table the guard keeps its earlier behaviour.
func TestDBLabelAccounts_AbsentTableLetsEverythingThrough(t *testing.T) {
	h := newDBHarness(t)
	if _, err := h.pool.Exec(h.ctx, `DROP TABLE label_broker_accounts`); err != nil {
		t.Fatalf("drop table: %v", err)
	}
	h.seedConnection(t, "ibkr", "main", dbKey, dbSecret)
	if err := h.connSvc.GuardBrokerAccounts(h.ctx, dbUser, "ibkr", "main", []string{"U0000001"}, false); err != nil {
		t.Fatalf("pin: %v", err)
	}
	if err := h.sync.UnpinBrokerAccounts(h.ctx, dbUser, "ibkr", "main"); err != nil {
		t.Fatalf("unpin: %v", err)
	}
	h.dropConnection(t, "main")
	if pinned, err := h.atConnect("main", "U0000002"); err != nil || pinned == "" {
		t.Fatalf("pin %q, error %v", pinned, err)
	}
}
