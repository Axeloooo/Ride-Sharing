package domain

import (
	"context"
	"errors"
	tripTypes "ride-sharing/services/trip-service/pkg/types"
	"ride-sharing/shared/types"

	"go.mongodb.org/mongo-driver/bson/primitive"

	pbd "ride-sharing/shared/proto/driver"
	pb "ride-sharing/shared/proto/trip"
)

type TripModel struct {
	ID       primitive.ObjectID `bson:"_id,omitempty"`
	UserId   string             `bson:"userId"`
	Status   string             `bson:"status"`
	RideFare *RideFareModel     `bson:"ridefare"`
	Driver   *pb.TripDriver     `bson:"driver"`
	// OfferedDriverID is the driver that driver-service offered this trip to.
	// Only that driver may accept or decline the trip while it is pending.
	OfferedDriverID string `bson:"offeredDriverId,omitempty"`
}

const (
	TripStatusPending  = "pending"
	TripStatusAccepted = "accepted"
)

var (
	// ErrInvalidDriverResponse is returned for accept/decline messages that are missing data.
	ErrInvalidDriverResponse = errors.New("invalid driver response")
	// ErrTripNotOfferedToDriver is returned when a driver responds to a trip that is not
	// pending or was not offered to them.
	ErrTripNotOfferedToDriver = errors.New("trip is not pending or was not offered to this driver")
)

func (t *TripModel) ToProto() *pb.Trip {
	return &pb.Trip{
		Id:           t.ID.Hex(),
		UserID:       t.UserId,
		SelectedFare: t.RideFare.ToProto(),
		Status:       t.Status,
		Driver:       t.Driver,
		Route:        t.RideFare.Route.ToProto(),
	}
}

type TripRepository interface {
	CreateTrip(ctx context.Context, trip *TripModel) (*TripModel, error)
	SaveRideFare(ctx context.Context, fare *RideFareModel) error
	GetRideFareByID(ctx context.Context, fareID string) (*RideFareModel, error)
	GetTripByID(ctx context.Context, id string) (*TripModel, error)
	// SetTripOffer records which driver a pending trip was offered to.
	SetTripOffer(ctx context.Context, tripID, driverID string) error
	// AcceptTrip atomically moves a trip from pending to accepted, but only if it was
	// offered to driver.Id. Returns ErrTripNotOfferedToDriver otherwise.
	AcceptTrip(ctx context.Context, tripID string, driver *pb.TripDriver) error
	// ClearTripOffer atomically removes the offer of a pending trip, but only if it was
	// offered to driverID. Returns ErrTripNotOfferedToDriver otherwise.
	ClearTripOffer(ctx context.Context, tripID, driverID string) error
}

type TripService interface {
	CreateTrip(ctx context.Context, fare *RideFareModel) (*TripModel, error)
	GetRoute(ctx context.Context, pickup, destination *types.Coordinate) (*tripTypes.OsrmApiResponse, error)
	EstimatePackagesPriceWithRoute(route *tripTypes.OsrmApiResponse) []*RideFareModel
	GenerateTripFares(ctx context.Context, fares []*RideFareModel, userID string, route *tripTypes.OsrmApiResponse) ([]*RideFareModel, error)
	GetAndValidateFare(ctx context.Context, fareID, UserID string) (*RideFareModel, error)
	GetTripByID(ctx context.Context, id string) (*TripModel, error)
	RecordTripOffer(ctx context.Context, tripID, driverID string) error
	AcceptTrip(ctx context.Context, tripID string, driver *pbd.Driver) (*TripModel, error)
	DeclineTrip(ctx context.Context, tripID, driverID string) (*TripModel, error)
}
