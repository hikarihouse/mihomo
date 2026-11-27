package route

import (
	"testing"
	"time"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httptest"
)

func TestParseConnectionsInterval(t *testing.T) {
	testCases := []struct {
		name    string
		input   string
		want    time.Duration
		wantErr bool
	}{
		{name: "Default", want: time.Second},
		{name: "Minimum", input: "1", want: time.Millisecond},
		{name: "Maximum", input: "60000", want: time.Minute},
		{name: "Zero", input: "0", wantErr: true},
		{name: "Negative", input: "-1", wantErr: true},
		{name: "AboveMaximum", input: "60001", wantErr: true},
		{name: "NotAnInteger", input: "invalid", wantErr: true},
		{name: "IntegerOverflow", input: "999999999999999999999999999999", wantErr: true},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := parseConnectionsInterval(testCase.input)
			if (err != nil) != testCase.wantErr {
				t.Fatalf("parseConnectionsInterval(%q) error = %v, wantErr %v", testCase.input, err, testCase.wantErr)
			}
			if err == nil && got != testCase.want {
				t.Errorf("parseConnectionsInterval(%q) = %s, want %s", testCase.input, got, testCase.want)
			}
		})
	}
}

func TestGetConnectionsRejectsInvalidInterval(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/?interval=0", nil)
	req.Header.Set("Upgrade", "websocket")
	recorder := httptest.NewRecorder()

	getConnections(recorder, req)

	if got := recorder.Result().StatusCode; got != http.StatusBadRequest {
		t.Fatalf("getConnections() status = %d, want %d", got, http.StatusBadRequest)
	}
}
