package connector

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

const lighterCSVHeader = "Market,Side,Date,Trade Value,Size,Price,Closed PnL,Fee,Role,Type\n"

func lighterCSVServer(t *testing.T, body string, announced string) (*Lighter, string) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if announced != "" {
			w.Header().Set("Content-Length", announced)
		}
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	l := NewLighter(&Credentials{APIKey: "1"})
	l.baseURL = srv.URL
	return l, srv.URL + "/export.csv"
}

func TestLighterCSV_CutTransferIsATransientError(t *testing.T) {
	l, url := lighterCSVServer(t, lighterCSVHeader+"ETH,buy,2030-01-02,10,1,10,0,0,taker,trade\n", "1000")

	done := make(chan error, 1)
	go func() {
		_, err := l.downloadCSV(context.Background(), url)
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, ErrTransient) {
			t.Fatalf("cut transfer: got %v, want a transient error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the read never returned")
	}
}

func TestLighterCSV_MalformedRowIsSkipped(t *testing.T) {
	l, url := lighterCSVServer(t, lighterCSVHeader+
		"ETH,buy\n"+
		"BTC,sell,2030-01-02,20,2,10,0,0,taker,trade\n", "")
	rows, err := l.downloadCSV(context.Background(), url)
	if err != nil || len(rows) != 1 || rows[0].Market != "BTC" {
		t.Fatalf("got %+v, %v, want the BTC row alone", rows, err)
	}
}
