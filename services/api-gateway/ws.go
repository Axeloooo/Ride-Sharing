package main

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"ride-sharing/services/api-gateway/grpc_clients"
	"ride-sharing/shared/contracts"
	"ride-sharing/shared/messaging"
	"ride-sharing/shared/proto/driver"

	"github.com/gorilla/websocket"
)

var (
	connManager = messaging.NewConnectionManager(allowedOrigins)
)

// registerConnection adds conn under userID. If the ID already has an open connection the
// new one is closed instead, so it cannot take over the existing socket.
func registerConnection(userID string, conn *websocket.Conn) bool {
	if err := connManager.Add(userID, conn); err != nil {
		_ = conn.WriteMessage(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "user already connected"))
		return false
	}
	return true
}

var errInvalidTripResponse = errors.New("trip response must contain a tripID")

// buildDriverTripResponse builds the accept/decline message for trip-service. Only the trip
// ID is read from the client; the driver is the one driver-service registered for this
// connection, so a client cannot respond as another driver.
func buildDriverTripResponse(clientData json.RawMessage, registeredDriver *driver.Driver) (messaging.DriverTripResponseData, error) {
	var data messaging.DriverTripResponseClientData
	if err := json.Unmarshal(clientData, &data); err != nil {
		return messaging.DriverTripResponseData{}, err
	}

	if data.TripID == "" || registeredDriver == nil || registeredDriver.GetId() == "" {
		return messaging.DriverTripResponseData{}, errInvalidTripResponse
	}

	return messaging.DriverTripResponseData{
		TripID: data.TripID,
		Driver: registeredDriver,
	}, nil
}

func handleRidersWebSocket(w http.ResponseWriter, r *http.Request, rb *messaging.RabbitMQ) {
	conn, err := connManager.Upgrade(w, r)
	if err != nil {
		log.Printf("WebSocket upgrade failed: %v", err)
		return
	}

	defer conn.Close()

	userID := r.URL.Query().Get("userID")
	if userID == "" {
		log.Println("No user ID provided")
		return
	}

	if !registerConnection(userID, conn) {
		return
	}
	defer connManager.Remove(userID, conn)

	queues := []string{
		messaging.NotifyRiderNoDriversFoundQueue,
		messaging.NotifyDriverAssignQueue,
		messaging.NotifyPaymentSessionCreatedQueue,
	}

	for _, q := range queues {
		consumer := messaging.NewQueueConsumer(rb, connManager, q)

		if err := consumer.Start(); err != nil {
			log.Printf("Failed to start consumer for queue %s: %v", q, err)
		}
	}

	for {
		_, message, err := conn.ReadMessage()
		if err != nil {
			log.Printf("Error reading message: %v", err)
			break
		}

		log.Printf("Received message: %s", message)
	}
}

func handleDriversWebSocket(w http.ResponseWriter, r *http.Request, rb *messaging.RabbitMQ) {
	conn, err := connManager.Upgrade(w, r)
	if err != nil {
		log.Printf("WebSocket upgrade failed: %v", err)
		return
	}

	defer conn.Close()

	userID := r.URL.Query().Get("userID")
	if userID == "" {
		log.Println("No user ID provided")
		return
	}

	packageSlug := r.URL.Query().Get("packageSlug")
	if packageSlug == "" {
		log.Println("No package slug provided")
		return
	}

	if !registerConnection(userID, conn) {
		return
	}

	ctx := r.Context()

	driverService, err := grpc_clients.NewDriverServiceClient()
	if err != nil {
		log.Fatal(err)
	}

	defer func() {
		connManager.Remove(userID, conn)

		driverService.Client.UnregisterDriver(ctx, &driver.RegisterDriverRequest{
			DriverID:    userID,
			PackageSlug: packageSlug,
		})
		driverService.Close()
		log.Println("Driver unregistered: ", userID)
	}()

	driverData, err := driverService.Client.RegisterDriver(ctx, &driver.RegisterDriverRequest{
		DriverID:    userID,
		PackageSlug: packageSlug,
	})
	if err != nil {
		log.Printf("Error registering driver: %v", err)
		return
	}

	msg := contracts.WSMessage{
		Type: contracts.DriverCmdRegister,
		Data: driverData.Driver,
	}

	if err := connManager.SendMessage(userID, msg); err != nil {
		log.Printf("Error sending message: %v", err)
		return
	}

	queues := []string{
		messaging.DriverCmdTripRequestQueue,
	}

	for _, q := range queues {
		consumer := messaging.NewQueueConsumer(rb, connManager, q)

		if err := consumer.Start(); err != nil {
			log.Printf("Failed to start consumer for queue %s: %v", q, err)
		}
	}

	for {
		_, message, err := conn.ReadMessage()
		if err != nil {
			log.Printf("Error reading message: %v", err)
			break
		}

		type driverMessage struct {
			Type string          `json:"type"`
			Data json.RawMessage `json:"data"`
		}

		var driverMsg driverMessage
		if err := json.Unmarshal(message, &driverMsg); err != nil {
			log.Printf("Error unmarshaling driver message: %v", err)
			continue
		}

		switch driverMsg.Type {
		case contracts.DriverCmdLocation:
			continue
		case contracts.DriverCmdTripAccept, contracts.DriverCmdTripDecline:
			response, err := buildDriverTripResponse(driverMsg.Data, driverData.Driver)
			if err != nil {
				log.Printf("Invalid %s message from driver %s: %v", driverMsg.Type, userID, err)
				continue
			}

			data, err := json.Marshal(response)
			if err != nil {
				log.Printf("Error marshaling trip response: %v", err)
				continue
			}

			if err := rb.PublishMessage(ctx, driverMsg.Type, contracts.AmqpMessage{
				OwnerID: userID,
				Data:    data,
			}); err != nil {
				log.Printf("Error publishing message to RabbitMQ: %v", err)
			}
		default:
			log.Printf("Unknown message type: %s", driverMsg.Type)
		}
	}
}
