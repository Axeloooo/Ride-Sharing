package events

import (
	"context"
	"encoding/json"
	"testing"

	"ride-sharing/services/trip-service/internal/domain"
	"ride-sharing/services/trip-service/internal/infrastructure/repository"
	"ride-sharing/services/trip-service/internal/service"
	tripTypes "ride-sharing/services/trip-service/pkg/types"
	"ride-sharing/shared/contracts"
	"ride-sharing/shared/messaging"
	pbd "ride-sharing/shared/proto/driver"
)

type published struct {
	routingKey string
	message    contracts.AmqpMessage
}

func newTestConsumer(t *testing.T) (*driverConsumer, domain.TripService, string, *[]published) {
	t.Helper()
	svc := service.NewService(repository.NewInmemRepository())
	var route tripTypes.OsrmApiResponse
	if err := json.Unmarshal([]byte(`{"routes":[{"distance":1,"duration":1,"geometry":{"coordinates":[[1,2]]}}]}`), &route); err != nil {
		t.Fatal(err)
	}
	trip, err := svc.CreateTrip(context.Background(), &domain.RideFareModel{
		UserID:            "rider-1",
		PackageSlug:       "sedan",
		TotalPriceInCents: 1500,
		Route:             &route,
	})
	if err != nil {
		t.Fatalf("CreateTrip: %v", err)
	}

	var sent []published
	c := &driverConsumer{
		service: svc,
		publish: func(ctx context.Context, routingKey string, message contracts.AmqpMessage) error {
			sent = append(sent, published{routingKey, message})
			return nil
		},
	}
	return c, svc, trip.ID.Hex(), &sent
}

func amqpBody(t *testing.T, data any) []byte {
	t.Helper()
	raw, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(contracts.AmqpMessage{OwnerID: "ignored", Data: raw})
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func offer(t *testing.T, c *driverConsumer, tripID, driverID string) {
	t.Helper()
	body := amqpBody(t, map[string]any{
		"trip":     map[string]any{"id": tripID},
		"driverID": driverID,
	})
	if err := c.handleTripOffer(context.Background(), body); err != nil {
		t.Fatalf("handleTripOffer: %v", err)
	}
}

func TestHandleTripAccept_PaymentUsesStoredDriver(t *testing.T) {
	c, svc, tripID, sent := newTestConsumer(t)
	offer(t, c, tripID, "driver-1")

	body := amqpBody(t, messaging.DriverTripResponseData{
		TripID: tripID,
		Driver: &pbd.Driver{Id: "driver-1", Name: "Real"},
	})
	if err := c.handleDriverResponse(context.Background(), contracts.DriverCmdTripAccept, body); err != nil {
		t.Fatalf("accept: %v", err)
	}

	trip, _ := svc.GetTripByID(context.Background(), tripID)
	if trip.Status != domain.TripStatusAccepted {
		t.Fatalf("status = %q, want accepted", trip.Status)
	}

	if len(*sent) != 2 {
		t.Fatalf("published %d messages, want 2", len(*sent))
	}
	if (*sent)[0].routingKey != contracts.TripEventDriverAssigned || (*sent)[0].message.OwnerID != "rider-1" {
		t.Errorf("first message = %s to %s", (*sent)[0].routingKey, (*sent)[0].message.OwnerID)
	}

	payment := (*sent)[1]
	if payment.routingKey != contracts.PaymentCmdCreateSession {
		t.Fatalf("second message = %s, want %s", payment.routingKey, contracts.PaymentCmdCreateSession)
	}
	var data messaging.PaymentTripResponseData
	if err := json.Unmarshal(payment.message.Data, &data); err != nil {
		t.Fatal(err)
	}
	if data.DriverID != "driver-1" || data.UserID != "rider-1" || data.Amount != 1500 {
		t.Errorf("payment data = %+v", data)
	}
}

func TestHandleTripAccept_RejectsOtherDriverWithoutPublishing(t *testing.T) {
	c, svc, tripID, sent := newTestConsumer(t)
	offer(t, c, tripID, "driver-1")

	body := amqpBody(t, messaging.DriverTripResponseData{
		TripID: tripID,
		Driver: &pbd.Driver{Id: "attacker"},
	})
	err := c.handleDriverResponse(context.Background(), contracts.DriverCmdTripAccept, body)
	if err == nil {
		t.Fatal("expected accept by a driver that was not offered the trip to fail")
	}
	if dropRejected(err) != nil {
		t.Errorf("rejected accept should be dropped, not retried: %v", err)
	}

	if len(*sent) != 0 {
		t.Errorf("published %d messages, want 0", len(*sent))
	}
	trip, _ := svc.GetTripByID(context.Background(), tripID)
	if trip.Status != domain.TripStatusPending {
		t.Errorf("status = %q, want pending", trip.Status)
	}
}

func TestHandleTripAccept_MissingDriverDoesNotPanic(t *testing.T) {
	c, _, tripID, sent := newTestConsumer(t)
	offer(t, c, tripID, "driver-1")

	for _, routingKey := range []string{contracts.DriverCmdTripAccept, contracts.DriverCmdTripDecline} {
		body := amqpBody(t, map[string]any{"tripId": tripID})
		err := c.handleDriverResponse(context.Background(), routingKey, body)
		if err == nil || dropRejected(err) != nil {
			t.Errorf("%s without driver: err = %v, want a dropped rejection", routingKey, err)
		}
	}
	if len(*sent) != 0 {
		t.Errorf("published %d messages, want 0", len(*sent))
	}
}

func TestHandleTripDecline_NotifiesStoredRider(t *testing.T) {
	c, _, tripID, sent := newTestConsumer(t)
	offer(t, c, tripID, "driver-1")

	body := amqpBody(t, messaging.DriverTripResponseData{
		TripID: tripID,
		Driver: &pbd.Driver{Id: "driver-1"},
	})
	if err := c.handleDriverResponse(context.Background(), contracts.DriverCmdTripDecline, body); err != nil {
		t.Fatalf("decline: %v", err)
	}

	if len(*sent) != 1 || (*sent)[0].routingKey != contracts.TripEventDriverNotInterested || (*sent)[0].message.OwnerID != "rider-1" {
		t.Fatalf("published = %+v", *sent)
	}
}
