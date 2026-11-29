package main

import (
	"encoding/json"
	"testing"

	"ride-sharing/shared/proto/driver"
)

func TestBuildDriverTripResponse_UsesRegisteredDriver(t *testing.T) {
	registered := &driver.Driver{Id: "driver-1", Name: "Registered"}

	// A client trying to accept as someone else: the extra fields must be ignored.
	clientData := json.RawMessage(`{
		"tripID": "trip-1",
		"riderID": "someone-else",
		"driver": {"id": "attacker", "name": "Spoofed"}
	}`)

	resp, err := buildDriverTripResponse(clientData, registered)
	if err != nil {
		t.Fatalf("buildDriverTripResponse: %v", err)
	}
	if resp.TripID != "trip-1" {
		t.Errorf("TripID = %q, want trip-1", resp.TripID)
	}
	if resp.Driver.GetId() != "driver-1" || resp.Driver.GetName() != "Registered" {
		t.Errorf("Driver = %+v, want the registered driver", resp.Driver)
	}
}

func TestBuildDriverTripResponse_RejectsMissingData(t *testing.T) {
	registered := &driver.Driver{Id: "driver-1"}

	cases := map[string]struct {
		data   string
		driver *driver.Driver
	}{
		"no trip ID":         {`{}`, registered},
		"invalid JSON":       {`not json`, registered},
		"no registration":    {`{"tripID":"trip-1"}`, nil},
		"registration no ID": {`{"tripID":"trip-1"}`, &driver.Driver{}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := buildDriverTripResponse(json.RawMessage(tc.data), tc.driver); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}

func TestIsAllowedOrigin(t *testing.T) {
	old := allowedOrigins
	allowedOrigins = []string{"http://localhost:3000", " https://app.example.com/ "}
	t.Cleanup(func() { allowedOrigins = old })

	for origin, want := range map[string]bool{
		"http://localhost:3000":   true,
		"https://app.example.com": true,
		"https://evil.example":    false,
		"http://localhost:3001":   false,
	} {
		if got := isAllowedOrigin(origin); got != want {
			t.Errorf("isAllowedOrigin(%q) = %v, want %v", origin, got, want)
		}
	}
}
