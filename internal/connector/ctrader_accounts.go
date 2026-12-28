package connector

import "strconv"

// AccountChooser is implemented by connectors whose credentials can reach
// several accounts at once, so that a connection already held to one keeps
// reading it.
type AccountChooser interface {
	// SetAccountChooser installs a choice among the granted accounts, asked
	// before the connector's own. "" leaves the choice to the connector.
	SetAccountChooser(choose func(granted []string) (string, error))
}

func ctraderAccountRef(a cTraderAccount) string {
	return strconv.FormatInt(a.CtidTraderAccountID, 10)
}

// SetAccountChooser implements AccountChooser.
func (c *CTrader) SetAccountChooser(choose func(granted []string) (string, error)) {
	c.accountChooser = choose
}

func (c *CTrader) selectAccount(accounts []cTraderAccount) (selected cTraderAccount, unpinned bool, err error) {
	if c.accountChooser != nil && c.pinnedAccountID == 0 && len(accounts) > 1 {
		granted := make([]string, len(accounts))
		for i, a := range accounts {
			granted[i] = ctraderAccountRef(a)
		}
		chosen, err := c.accountChooser(granted)
		if err != nil {
			return cTraderAccount{}, false, err
		}
		for i, ref := range granted {
			if ref == chosen {
				return accounts[i], false, nil
			}
		}
	}
	return selectCTraderAccount(accounts, c.pinnedAccountID)
}

// SetAccountGuard implements AccountScoped.
func (c *CTrader) SetAccountGuard(guard func(accounts []string, past bool) error) {
	c.accountGuard = guard
}

// MeasuredAccounts implements AccountScoped: the account the connection test
// or the last read selected among those the token grants.
func (c *CTrader) MeasuredAccounts() []string {
	id := c.measuredAccount.Load()
	if id == 0 {
		return nil
	}
	return []string{strconv.FormatInt(id, 10)}
}
