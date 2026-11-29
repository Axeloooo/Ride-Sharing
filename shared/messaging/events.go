package messaging

import (
	pbd "ride-sharing/shared/proto/driver"
	pb "ride-sharing/shared/proto/trip"
)

const (
	FindAvailableDriversQueue        = "find_available_drivers"
	DriverCmdTripRequestQueue        = "driver_cmd_trip_request"
	DriverTripResponseQueue          = "driver_trip_response"
	NotifyRiderNoDriversFoundQueue   = "notify_driver_no_drivers_found"
	NotifyDriverAssignQueue          = "notify_driver_assign"
	PaymentTripResponseQueue         = "payment_trip_response"
	NotifyPaymentSessionCreatedQueue = "notify_payment_session_created"
	DeadLetterQueue                  = "dead_letter_queue"
	// TripDriverOfferQueue lets trip-service record which driver each trip was offered to.
	TripDriverOfferQueue = "trip_driver_offer"
)

type TripEventData struct {
	Trip *pb.Trip `json:"trip"`
}

// DriverTripRequestData is published by driver-service when it offers a trip to a driver.
type DriverTripRequestData struct {
	Trip     *pb.Trip `json:"trip"`
	DriverID string   `json:"driverID"`
}

// DriverTripResponseData is published by the API gateway when a driver accepts or declines
// a trip. Driver is the driver registered on the gateway connection, never client input.
type DriverTripResponseData struct {
	Driver *pbd.Driver `json:"driver"`
	TripID string      `json:"tripId"`
}

// DriverTripResponseClientData is the only data the gateway reads from a driver's
// accept/decline WebSocket message.
type DriverTripResponseClientData struct {
	TripID string `json:"tripID"`
}

type PaymentEventSessionCreatedData struct {
	TripID    string  `json:"tripID"`
	SessionID string  `json:"sessionID"`
	Amount    float64 `json:"amount"`
	Currency  string  `json:"currency"`
}

type PaymentTripResponseData struct {
	TripID   string  `json:"tripID"`
	UserID   string  `json:"userID"`
	DriverID string  `json:"driverID"`
	Amount   float64 `json:"amount"`
	Currency string  `json:"currency"`
}
