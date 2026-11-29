package service

import (
	"context"
	"errors"
	"testing"

	"ride-sharing/services/trip-service/internal/domain"
	"ride-sharing/services/trip-service/internal/infrastructure/repository"
	pbd "ride-sharing/shared/proto/driver"
)

func newPendingTrip(t *testing.T) (*service, string) {
	t.Helper()
	svc := NewService(repository.NewInmemRepository())
	trip, err := svc.CreateTrip(context.Background(), &domain.RideFareModel{
		UserID:            "rider-1",
		PackageSlug:       "sedan",
		TotalPriceInCents: 1234,
	})
	if err != nil {
		t.Fatalf("CreateTrip: %v", err)
	}
	return svc, trip.ID.Hex()
}

func driverWithID(id string) *pbd.Driver {
	return &pbd.Driver{Id: id, Name: "Driver " + id, CarPlate: "ABC"}
}

func TestAcceptTrip_OfferedDriverCanAccept(t *testing.T) {
	ctx := context.Background()
	svc, tripID := newPendingTrip(t)

	if err := svc.RecordTripOffer(ctx, tripID, "driver-1"); err != nil {
		t.Fatalf("RecordTripOffer: %v", err)
	}

	trip, err := svc.AcceptTrip(ctx, tripID, driverWithID("driver-1"))
	if err != nil {
		t.Fatalf("AcceptTrip: %v", err)
	}
	if trip.Status != domain.TripStatusAccepted {
		t.Errorf("status = %q, want %q", trip.Status, domain.TripStatusAccepted)
	}
	if trip.Driver.GetId() != "driver-1" {
		t.Errorf("driver = %q, want driver-1", trip.Driver.GetId())
	}
}

func TestAcceptTrip_RejectsDriverThatWasNotOffered(t *testing.T) {
	ctx := context.Background()
	svc, tripID := newPendingTrip(t)

	if err := svc.RecordTripOffer(ctx, tripID, "driver-1"); err != nil {
		t.Fatalf("RecordTripOffer: %v", err)
	}

	_, err := svc.AcceptTrip(ctx, tripID, driverWithID("attacker"))
	if !errors.Is(err, domain.ErrTripNotOfferedToDriver) {
		t.Fatalf("err = %v, want ErrTripNotOfferedToDriver", err)
	}

	trip, _ := svc.GetTripByID(ctx, tripID)
	if trip.Status != domain.TripStatusPending || trip.Driver.GetId() != "" {
		t.Errorf("trip changed: status=%q driver=%q", trip.Status, trip.Driver.GetId())
	}
}

func TestAcceptTrip_RejectsTripWithoutOffer(t *testing.T) {
	svc, tripID := newPendingTrip(t)

	_, err := svc.AcceptTrip(context.Background(), tripID, driverWithID("driver-1"))
	if !errors.Is(err, domain.ErrTripNotOfferedToDriver) {
		t.Fatalf("err = %v, want ErrTripNotOfferedToDriver", err)
	}
}

func TestAcceptTrip_CannotOverwriteAcceptedTrip(t *testing.T) {
	ctx := context.Background()
	svc, tripID := newPendingTrip(t)

	if err := svc.RecordTripOffer(ctx, tripID, "driver-1"); err != nil {
		t.Fatalf("RecordTripOffer: %v", err)
	}
	if _, err := svc.AcceptTrip(ctx, tripID, driverWithID("driver-1")); err != nil {
		t.Fatalf("first AcceptTrip: %v", err)
	}

	// A new offer on an accepted trip is refused, so it cannot be re-assigned either.
	if err := svc.RecordTripOffer(ctx, tripID, "driver-2"); !errors.Is(err, domain.ErrTripNotOfferedToDriver) {
		t.Errorf("RecordTripOffer on accepted trip: err = %v, want ErrTripNotOfferedToDriver", err)
	}
	if _, err := svc.AcceptTrip(ctx, tripID, driverWithID("driver-2")); !errors.Is(err, domain.ErrTripNotOfferedToDriver) {
		t.Errorf("second AcceptTrip: err = %v, want ErrTripNotOfferedToDriver", err)
	}
	if _, err := svc.AcceptTrip(ctx, tripID, driverWithID("driver-1")); !errors.Is(err, domain.ErrTripNotOfferedToDriver) {
		t.Errorf("repeated AcceptTrip: err = %v, want ErrTripNotOfferedToDriver", err)
	}

	trip, _ := svc.GetTripByID(ctx, tripID)
	if trip.Driver.GetId() != "driver-1" {
		t.Errorf("driver = %q, want driver-1", trip.Driver.GetId())
	}
}

func TestAcceptTrip_RejectsMissingData(t *testing.T) {
	ctx := context.Background()
	svc, tripID := newPendingTrip(t)
	_ = svc.RecordTripOffer(ctx, tripID, "driver-1")

	cases := map[string]struct {
		tripID string
		driver *pbd.Driver
	}{
		"nil driver":      {tripID, nil},
		"empty driver ID": {tripID, &pbd.Driver{}},
		"empty trip ID":   {"", driverWithID("driver-1")},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := svc.AcceptTrip(ctx, tc.tripID, tc.driver)
			if !errors.Is(err, domain.ErrInvalidDriverResponse) {
				t.Fatalf("err = %v, want ErrInvalidDriverResponse", err)
			}
		})
	}
}

func TestDeclineTrip_OnlyOfferedDriverAndThenCannotAccept(t *testing.T) {
	ctx := context.Background()
	svc, tripID := newPendingTrip(t)
	_ = svc.RecordTripOffer(ctx, tripID, "driver-1")

	if _, err := svc.DeclineTrip(ctx, tripID, "attacker"); !errors.Is(err, domain.ErrTripNotOfferedToDriver) {
		t.Fatalf("decline by other driver: err = %v, want ErrTripNotOfferedToDriver", err)
	}

	if _, err := svc.DeclineTrip(ctx, tripID, "driver-1"); err != nil {
		t.Fatalf("DeclineTrip: %v", err)
	}

	if _, err := svc.AcceptTrip(ctx, tripID, driverWithID("driver-1")); !errors.Is(err, domain.ErrTripNotOfferedToDriver) {
		t.Fatalf("accept after decline: err = %v, want ErrTripNotOfferedToDriver", err)
	}
}
