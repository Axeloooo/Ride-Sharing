package repository

import (
	"context"

	"ride-sharing/services/trip-service/internal/domain"
	"ride-sharing/shared/db"
	pb "ride-sharing/shared/proto/trip"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
)

type mongoRepository struct {
	db *mongo.Database
}

func NewMongoRepository(db *mongo.Database) *mongoRepository {
	return &mongoRepository{db: db}
}

func (r *mongoRepository) CreateTrip(ctx context.Context, trip *domain.TripModel) (*domain.TripModel, error) {
	result, err := r.db.Collection(db.TripsCollection).InsertOne(ctx, trip)
	if err != nil {
		return nil, err
	}

	trip.ID = result.InsertedID.(primitive.ObjectID)

	return trip, nil
}

func (r *mongoRepository) GetTripByID(ctx context.Context, id string) (*domain.TripModel, error) {
	_id, err := primitive.ObjectIDFromHex(id)
	if err != nil {
		return nil, err
	}

	result := r.db.Collection(db.TripsCollection).FindOne(ctx, bson.M{"_id": _id})
	if result.Err() != nil {
		return nil, result.Err()
	}

	var trip domain.TripModel
	err = result.Decode(&trip)
	if err != nil {
		return nil, err
	}

	return &trip, nil
}

func (r *mongoRepository) SetTripOffer(ctx context.Context, tripID, driverID string) error {
	_id, err := primitive.ObjectIDFromHex(tripID)
	if err != nil {
		return domain.ErrTripNotOfferedToDriver
	}

	filter := bson.M{"_id": _id, "status": domain.TripStatusPending}
	update := bson.M{"$set": bson.M{"offeredDriverId": driverID}}

	result, err := r.db.Collection(db.TripsCollection).UpdateOne(ctx, filter, update)
	if err != nil {
		return err
	}

	if result.MatchedCount == 0 {
		return domain.ErrTripNotOfferedToDriver
	}

	return nil
}

// AcceptTrip is a single conditional update, so two concurrent accepts cannot both win and an
// already-accepted trip cannot be overwritten.
func (r *mongoRepository) AcceptTrip(ctx context.Context, tripID string, driver *pb.TripDriver) error {
	_id, err := primitive.ObjectIDFromHex(tripID)
	if err != nil || driver.GetId() == "" {
		return domain.ErrTripNotOfferedToDriver
	}

	filter := bson.M{
		"_id":             _id,
		"status":          domain.TripStatusPending,
		"offeredDriverId": driver.GetId(),
	}
	update := bson.M{"$set": bson.M{
		"status": domain.TripStatusAccepted,
		"driver": driver,
	}}

	result, err := r.db.Collection(db.TripsCollection).UpdateOne(ctx, filter, update)
	if err != nil {
		return err
	}

	if result.MatchedCount == 0 {
		return domain.ErrTripNotOfferedToDriver
	}

	return nil
}

func (r *mongoRepository) ClearTripOffer(ctx context.Context, tripID, driverID string) error {
	_id, err := primitive.ObjectIDFromHex(tripID)
	if err != nil || driverID == "" {
		return domain.ErrTripNotOfferedToDriver
	}

	filter := bson.M{
		"_id":             _id,
		"status":          domain.TripStatusPending,
		"offeredDriverId": driverID,
	}
	update := bson.M{"$unset": bson.M{"offeredDriverId": ""}}

	result, err := r.db.Collection(db.TripsCollection).UpdateOne(ctx, filter, update)
	if err != nil {
		return err
	}

	if result.MatchedCount == 0 {
		return domain.ErrTripNotOfferedToDriver
	}

	return nil
}

func (r *mongoRepository) SaveRideFare(ctx context.Context, fare *domain.RideFareModel) error {
	result, err := r.db.Collection(db.RideFaresCollection).InsertOne(ctx, fare)
	if err != nil {
		return err
	}

	fare.ID = result.InsertedID.(primitive.ObjectID)

	return nil
}

func (r *mongoRepository) GetRideFareByID(ctx context.Context, id string) (*domain.RideFareModel, error) {
	_id, err := primitive.ObjectIDFromHex(id)
	if err != nil {
		return nil, err
	}

	result := r.db.Collection(db.RideFaresCollection).FindOne(ctx, bson.M{"_id": _id})
	if result.Err() != nil {
		return nil, result.Err()
	}

	var fare domain.RideFareModel
	err = result.Decode(&fare)
	if err != nil {
		return nil, err
	}

	return &fare, nil
}
