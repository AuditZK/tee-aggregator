package service

import (
	"testing"

	"github.com/trackrecord/enclave/internal/repository"
)

func TestIsRequestedRow(t *testing.T) {
	row := &repository.ExchangeConnection{UserUID: "user-a", Exchange: "mt5"}
	if !isRequestedRow(row, "user-a", "Exness") {
		t.Error("the alias of the stored venue was refused")
	}
	if isRequestedRow(row, "user-b", "mt5") {
		t.Error("another user's row was accepted")
	}
	if isRequestedRow(row, "user-a", "binance") {
		t.Error("another venue's row was accepted")
	}
}
