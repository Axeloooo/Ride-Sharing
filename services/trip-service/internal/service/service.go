package service

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"ride-sharing/services/trip-service/internal/domain"
	tripTypes "ride-sharing/services/trip-service/pkg/types"

	"ride-sharing/shared/proto/trip"
	"ride-sharing/shared/types"

	pbd "ride-sharing/shared/proto/driver"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

type service struct {
	repo domain.TripRepository
}

func NewService(repo domain.TripRepository) *service {
	return &service{
		repo: repo,
	}
}

func (s *service) CreateTrip(ctx context.Context, fare *domain.RideFareModel) (*domain.TripModel, error) {
	t := &domain.TripModel{
		ID:       primitive.NewObjectID(),
		UserId:   fare.UserID,
		Status:   domain.TripStatusPending,
		RideFare: fare,
		Driver:   &trip.TripDriver{},
	}

	return s.repo.CreateTrip(ctx, t)
}

func (s *service) GetRoute(ctx context.Context, pickup, destination *types.Coordinate) (*tripTypes.OsrmApiResponse, error) {
	baseURL := "https://osrm.selfmadeengineer.com"
	url := fmt.Sprintf(
		"%s/route/v1/driving/%f,%f;%f,%f?overview=full&geometries=geojson",
		baseURL,
		pickup.Longitude, pickup.Latitude,
		destination.Longitude, destination.Latitude,
	)

	resp, err := http.Get(url)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch route from OSRM API: %v", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read the response: %v", err)
	}

	var routeResp tripTypes.OsrmApiResponse
	if err := json.Unmarshal(body, &routeResp); err != nil {
		return nil, fmt.Errorf("failed to parse response: %v", err)
	}

	return &routeResp, nil
}

func (s *service) EstimatePackagesPriceWithRoute(route *tripTypes.OsrmApiResponse) []*domain.RideFareModel {
	baseFares := getBaseFares()
	estimatedFares := make([]*domain.RideFareModel, len(baseFares))

	for i, f := range baseFares {
		estimatedFares[i] = estimateFareRoute(f, route)
	}

	return estimatedFares
}

func (s *service) GenerateTripFares(ctx context.Context, rideFares []*domain.RideFareModel, userID string, route *tripTypes.OsrmApiResponse) ([]*domain.RideFareModel, error) {
	fares := make([]*domain.RideFareModel, len(rideFares))

	for i, f := range rideFares {
		id := primitive.NewObjectID()
		fare := &domain.RideFareModel{
			UserID:            userID,
			ID:                id,
			TotalPriceInCents: f.TotalPriceInCents,
			PackageSlug:       f.PackageSlug,
			Route:             route,
		}

		if err := s.repo.SaveRideFare(ctx, fare); err != nil {
			return nil, fmt.Errorf("failed to save trip fare: %w", err)
		}

		fares[i] = fare
	}

	return fares, nil
}

func (s *service) GetAndValidateFare(ctx context.Context, fareID, userID string) (*domain.RideFareModel, error) {
	fare, err := s.repo.GetRideFareByID(ctx, fareID)
	if err != nil {
		return nil, fmt.Errorf("failed to get trip fare: %w", err)
	}

	if fare == nil {
		return nil, fmt.Errorf("fare does not exist")
	}

	if userID != fare.UserID {
		return nil, fmt.Errorf("fare does not belong to the user")
	}

	return fare, nil
}

func estimateFareRoute(f *domain.RideFareModel, route *tripTypes.OsrmApiResponse) *domain.RideFareModel {
	pricingConfig := tripTypes.DefaultPricingConfig()
	carPackagePrice := f.TotalPriceInCents

	distanceKm := route.Routes[0].Distance
	durationInMinutes := route.Routes[0].Duration

	distanceFare := distanceKm * pricingConfig.PricePerUnitOfDistance
	timeFare := durationInMinutes * pricingConfig.PricingPerMinute

	totalPrice := carPackagePrice + distanceFare + timeFare

	return &domain.RideFareModel{
		TotalPriceInCents: totalPrice,
		PackageSlug:       f.PackageSlug,
	}
}

func getBaseFares() []*domain.RideFareModel {
	return []*domain.RideFareModel{
		{
			PackageSlug:       "sedan",
			TotalPriceInCents: 100,
		},
		{
			PackageSlug:       "suv",
			TotalPriceInCents: 200,
		},
		{
			PackageSlug:       "van",
			TotalPriceInCents: 300,
		},
		{
			PackageSlug:       "luxury",
			TotalPriceInCents: 400,
		},
	}
}

func (s *service) GetTripByID(ctx context.Context, id string) (*domain.TripModel, error) {
	return s.repo.GetTripByID(ctx, id)
}

// RecordTripOffer stores which driver a pending trip was offered to, so that only that
// driver can accept or decline it.
func (s *service) RecordTripOffer(ctx context.Context, tripID, driverID string) error {
	if tripID == "" || driverID == "" {
		return domain.ErrInvalidDriverResponse
	}
	return s.repo.SetTripOffer(ctx, tripID, driverID)
}

// AcceptTrip assigns the driver to the trip. It only succeeds while the trip is pending and
// was offered to this driver, so a trip cannot be taken by another driver or re-accepted.
// It returns the stored trip after the update.
func (s *service) AcceptTrip(ctx context.Context, tripID string, driver *pbd.Driver) (*domain.TripModel, error) {
	if tripID == "" || driver == nil || driver.GetId() == "" {
		return nil, domain.ErrInvalidDriverResponse
	}

	if err := s.repo.AcceptTrip(ctx, tripID, &trip.TripDriver{
		Id:             driver.GetId(),
		Name:           driver.GetName(),
		CarPlate:       driver.GetCarPlate(),
		ProfilePicture: driver.GetProfilePicture(),
	}); err != nil {
		return nil, err
	}

	return s.repo.GetTripByID(ctx, tripID)
}

// DeclineTrip withdraws the offer made to driverID. It only succeeds while the trip is
// pending and was offered to this driver. It returns the stored trip.
func (s *service) DeclineTrip(ctx context.Context, tripID, driverID string) (*domain.TripModel, error) {
	if tripID == "" || driverID == "" {
		return nil, domain.ErrInvalidDriverResponse
	}

	if err := s.repo.ClearTripOffer(ctx, tripID, driverID); err != nil {
		return nil, err
	}

	return s.repo.GetTripByID(ctx, tripID)
}
