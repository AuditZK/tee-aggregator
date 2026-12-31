package signing

import (
	"encoding/json"
	"testing"
)

func TestPayloads_RefuseNullDrawdownPeriod(t *testing.T) {
	var report SignedReport
	if err := json.Unmarshal([]byte(`{"drawdown_data":{}}`), &report); err != nil {
		t.Fatal(err)
	}
	if report.DrawdownData == nil {
		t.Fatal("drawdown data not read from the file")
	}
	if _, err := CanonicalPayload(&report); err != nil {
		t.Fatalf("report without periods refused: %v", err)
	}

	report.DrawdownData.Periods = []*DrawdownPeriod{{}, nil}
	if _, err := CanonicalPayload(&report); err == nil {
		t.Error("canonical payload accepted a null period")
	}
	if _, err := PercentPayload(&report); err == nil {
		t.Error("percent payload accepted a null period")
	}
}
