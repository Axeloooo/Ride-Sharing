package events

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"ride-sharing/services/trip-service/internal/domain"
	"ride-sharing/shared/contracts"
	"ride-sharing/shared/messaging"
	"ride-sharing/shared/retry"

	"github.com/rabbitmq/amqp091-go"

	pb "ride-sharing/shared/proto/driver"
)

type publishFunc func(ctx context.Context, routingKey string, message contracts.AmqpMessage) error

type driverConsumer struct {
	rabbitmq *messaging.RabbitMQ
	publish  publishFunc
	service  domain.TripService
}

func NewDriverConsumer(rabbitmq *messaging.RabbitMQ, service domain.TripService) *driverConsumer {
	return &driverConsumer{
		rabbitmq: rabbitmq,
		publish:  rabbitmq.PublishMessage,
		service:  service,
	}
}

// Listen consumes driver accept/decline responses.
func (c *driverConsumer) Listen() error {
	return c.rabbitmq.ConsumeMessage(messaging.DriverTripResponseQueue, func(ctx context.Context, msg amqp091.Delivery) error {
		return dropRejected(c.handleDriverResponse(ctx, msg.RoutingKey, msg.Body))
	})
}

// ListenForOffers records which driver each trip was offered to, so only that driver can
// accept or decline it.
func (c *driverConsumer) ListenForOffers() error {
	return c.rabbitmq.ConsumeMessage(messaging.TripDriverOfferQueue, func(ctx context.Context, msg amqp091.Delivery) error {
		return dropRejected(c.handleTripOffer(ctx, msg.Body))
	})
}

// errMalformedMessage marks messages that can never be processed, so retrying is pointless.
var errMalformedMessage = errors.New("malformed message")

// dropRejected acknowledges messages that were rejected on purpose (bad data or a driver
// responding to a trip it was not offered) instead of retrying them, so a client sending
// bogus responses cannot keep the consumer busy with retries.
func dropRejected(err error) error {
	if errors.Is(err, errMalformedMessage) ||
		errors.Is(err, domain.ErrInvalidDriverResponse) ||
		errors.Is(err, domain.ErrTripNotOfferedToDriver) {
		log.Printf("Rejected driver message: %v", err)
		return nil
	}
	return err
}

func (c *driverConsumer) handleTripOffer(ctx context.Context, body []byte) error {
	var message contracts.AmqpMessage
	if err := json.Unmarshal(body, &message); err != nil {
		return fmt.Errorf("%w: %v", errMalformedMessage, err)
	}

	var payload messaging.DriverTripRequestData
	if err := json.Unmarshal(message.Data, &payload); err != nil {
		return fmt.Errorf("%w: %v", errMalformedMessage, err)
	}

	if payload.Trip == nil {
		return domain.ErrInvalidDriverResponse
	}

	return c.service.RecordTripOffer(ctx, payload.Trip.GetId(), payload.DriverID)
}

func (c *driverConsumer) handleDriverResponse(ctx context.Context, routingKey string, body []byte) error {
	var message contracts.AmqpMessage
	if err := json.Unmarshal(body, &message); err != nil {
		return fmt.Errorf("%w: %v", errMalformedMessage, err)
	}

	var payload messaging.DriverTripResponseData
	if err := json.Unmarshal(message.Data, &payload); err != nil {
		return fmt.Errorf("%w: %v", errMalformedMessage, err)
	}

	switch routingKey {
	case contracts.DriverCmdTripAccept:
		return c.handleTripAccepted(ctx, payload.TripID, payload.Driver)
	case contracts.DriverCmdTripDecline:
		return c.handleTripDeclined(ctx, payload.TripID, payload.Driver)
	}

	log.Printf("unknown trip event: %s", routingKey)

	return nil
}

func (c *driverConsumer) handleTripAccepted(ctx context.Context, tripID string, driver *pb.Driver) error {
	// AcceptTrip only succeeds if the trip is still pending and was offered to this driver.
	trip, err := c.service.AcceptTrip(ctx, tripID, driver)
	if err != nil {
		return err
	}

	if trip == nil || trip.Driver == nil || trip.RideFare == nil {
		return fmt.Errorf("accepted trip %s could not be loaded", tripID)
	}

	marshalledTrip, err := json.Marshal(trip)
	if err != nil {
		return err
	}

	// The driver and amount come from the stored trip, not from the message.
	marshalledPayload, err := json.Marshal(messaging.PaymentTripResponseData{
		TripID:   tripID,
		UserID:   trip.UserId,
		DriverID: trip.Driver.GetId(),
		Amount:   trip.RideFare.TotalPriceInCents,
		Currency: "USD",
	})
	if err != nil {
		return err
	}

	// The trip is already accepted at this point, so retrying the whole handler would be
	// rejected. Retry only the publishing.
	return retry.WithBackoff(ctx, retry.DefaultConfig(), func() error {
		if err := c.publish(ctx, contracts.TripEventDriverAssigned, contracts.AmqpMessage{
			OwnerID: trip.UserId,
			Data:    marshalledTrip,
		}); err != nil {
			return err
		}

		return c.publish(ctx, contracts.PaymentCmdCreateSession, contracts.AmqpMessage{
			OwnerID: trip.UserId,
			Data:    marshalledPayload,
		})
	})
}

func (c *driverConsumer) handleTripDeclined(ctx context.Context, tripID string, driver *pb.Driver) error {
	trip, err := c.service.DeclineTrip(ctx, tripID, driver.GetId())
	if err != nil {
		return err
	}

	if trip == nil || trip.RideFare == nil {
		return fmt.Errorf("declined trip %s could not be loaded", tripID)
	}

	marshalledPayload, err := json.Marshal(messaging.TripEventData{
		Trip: trip.ToProto(),
	})
	if err != nil {
		return err
	}

	// The rider is taken from the stored trip, not from the message.
	return c.publish(ctx, contracts.TripEventDriverNotInterested, contracts.AmqpMessage{
		OwnerID: trip.UserId,
		Data:    marshalledPayload,
	})
}
