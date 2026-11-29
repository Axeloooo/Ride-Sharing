package repository

import (
	"context"
	"fmt"
	"ride-sharing/services/trip-service/internal/domain"
	pb "ride-sharing/shared/proto/trip"
	"sync"
)

type inmemRepository struct {
	mu        sync.Mutex
	trips     map[string]*domain.TripModel
	rideFares map[string]*domain.RideFareModel
}

func NewInmemRepository() *inmemRepository {
	return &inmemRepository{
		trips:     make(map[string]*domain.TripModel),
		rideFares: make(map[string]*domain.RideFareModel),
	}
}

func (r *inmemRepository) CreateTrip(ctx context.Context, trip *domain.TripModel) (*domain.TripModel, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.trips[trip.ID.Hex()] = trip
	return trip, nil
}

func (r *inmemRepository) SaveRideFare(ctx context.Context, f *domain.RideFareModel) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rideFares[f.ID.Hex()] = f
	return nil
}

func (r *inmemRepository) GetRideFareByID(ctx context.Context, fareID string) (*domain.RideFareModel, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	fare, exists := r.rideFares[fareID]
	if !exists {
		return nil, fmt.Errorf("fare does not exist with ID: %s", fareID)
	}
	return fare, nil
}

func (r *inmemRepository) GetTripByID(ctx context.Context, id string) (*domain.TripModel, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	trip, ok := r.trips[id]
	if !ok {
		return nil, nil
	}
	return trip, nil
}

func (r *inmemRepository) SetTripOffer(ctx context.Context, tripID, driverID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	trip, ok := r.trips[tripID]
	if !ok || trip.Status != domain.TripStatusPending {
		return domain.ErrTripNotOfferedToDriver
	}
	trip.OfferedDriverID = driverID
	return nil
}

func (r *inmemRepository) AcceptTrip(ctx context.Context, tripID string, driver *pb.TripDriver) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	trip, ok := r.trips[tripID]
	if !ok || trip.Status != domain.TripStatusPending || trip.OfferedDriverID == "" || trip.OfferedDriverID != driver.GetId() {
		return domain.ErrTripNotOfferedToDriver
	}
	trip.Status = domain.TripStatusAccepted
	trip.Driver = driver
	return nil
}

func (r *inmemRepository) ClearTripOffer(ctx context.Context, tripID, driverID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	trip, ok := r.trips[tripID]
	if !ok || trip.Status != domain.TripStatusPending || trip.OfferedDriverID == "" || trip.OfferedDriverID != driverID {
		return domain.ErrTripNotOfferedToDriver
	}
	trip.OfferedDriverID = ""
	return nil
}
