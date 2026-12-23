package server

import (
	"errors"

	"github.com/trackrecord/enclave/internal/errsanitize"
	"github.com/trackrecord/enclave/internal/service"
)

// brokerAccountRefusal is the message of a connection refused for the broker
// accounts it reads, "" for any other error.
func brokerAccountRefusal(err error) string {
	switch {
	case errors.Is(err, service.ErrBrokerAccountsChanged):
		return errsanitize.MsgBrokerAccountsChanged
	case errors.Is(err, service.ErrBrokerAccountMeasured):
		return errsanitize.MsgBrokerAccountMeasured
	case errors.Is(err, service.ErrLabelHoldsOtherAccount):
		return errsanitize.MsgLabelHoldsOtherAccount
	}
	return ""
}
