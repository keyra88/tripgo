package trip

import (
	"context"

	"google.golang.org/grpc"

	tripv1 "github.com/keyra88/tripgo/internal/generated/trip/v1"
	"github.com/keyra88/tripgo/internal/grpc/trip/addposition"
	"github.com/keyra88/tripgo/internal/grpc/trip/create"
	"github.com/keyra88/tripgo/internal/grpc/trip/finish"
	"github.com/keyra88/tripgo/internal/grpc/trip/get"
	"github.com/keyra88/tripgo/internal/grpc/trip/listpositions"
	"github.com/keyra88/tripgo/internal/grpc/trip/watchpositions"
)

type Usecases struct {
	Create         create.Execute
	Get            get.Execute
	Finish         finish.Execute
	AddPosition    addposition.Execute
	ListPositions  listpositions.Execute
	WatchPositions *watchpositions.Handler
}

type Server struct {
	tripv1.UnimplementedTripServiceServer
	usecases Usecases
}

func New(usecases Usecases) *Server {
	return &Server{usecases: usecases}
}

func (s *Server) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	return create.Handle(ctx, req, s.usecases.Create)
}

func (s *Server) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return get.Handle(ctx, req, s.usecases.Get)
}

func (s *Server) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return finish.Handle(ctx, req, s.usecases.Finish)
}

func (s *Server) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	return addposition.Handle(ctx, req, s.usecases.AddPosition)
}

func (s *Server) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	return listpositions.Handle(ctx, req, s.usecases.ListPositions)
}

func (s *Server) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	if s.usecases.WatchPositions == nil {
		return s.UnimplementedTripServiceServer.WatchTripPositions(req, stream)
	}
	return s.usecases.WatchPositions.Handle(req, stream)
}
