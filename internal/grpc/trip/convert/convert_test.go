package convert_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/keyra88/tripgo/internal/domain/trip"
	tripv1 "github.com/keyra88/tripgo/internal/generated/trip/v1"
	"github.com/keyra88/tripgo/internal/grpc/trip/convert"
)

func TestTimestampConversion(t *testing.T) {
	zero := time.Time{}
	now := time.Date(2026, 8, 24, 12, 0, 0, 123, time.FixedZone("MSK", 3*3600))
	tests := []struct {
		name string
		in   *timestamppb.Timestamp
		want time.Time
	}{
		{name: "absent", in: nil, want: zero},
		{name: "go zero", in: timestamppb.New(zero), want: zero},
		{name: "unix epoch", in: &timestamppb.Timestamp{}, want: time.Unix(0, 0)},
		{name: "known instant", in: timestamppb.New(now), want: now},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			at, err := convert.Time(tc.in, "recorded_at")
			require.NoError(t, err)
			require.True(t, tc.want.Equal(at))
			pb := convert.Position(&domain.Position{RecordedAt: at})
			if at.IsZero() {
				require.Nil(t, pb.GetRecordedAt())
			} else {
				require.True(t, tc.want.Equal(pb.GetRecordedAt().AsTime()))
			}
		})
	}
	_, err := convert.Time(&timestamppb.Timestamp{Nanos: -1}, "recorded_at")
	require.ErrorAs(t, err, new(*domain.ValidationError))
}

func TestTripAndPointConversion(t *testing.T) {
	require.Nil(t, convert.Trip(nil))
	require.Nil(t, convert.Position(nil))
	_, err := convert.Point(nil, "start_point")
	require.Error(t, err)
	empty := convert.Trip(&domain.Trip{})
	require.Equal(t, tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED, empty.GetStatus())
	require.Nil(t, empty.GetStartedAt())
	require.Nil(t, empty.GetFinishedAt())
	require.Nil(t, empty.GetLastPositionAt())

	id := uuid.New()
	at := time.Now().UTC()
	input := &domain.Trip{
		ID: id, Price: 6_000_000_000, Status: domain.StatusCompleted,
		StartPoint: domain.Point{Latitude: 1, Longitude: -2}, StartedAt: at, FinishedAt: &at, LastPositionAt: &at,
	}
	pb := convert.Trip(input)
	point, err := convert.Point(pb.GetStartPoint(), "start_point")
	require.NoError(t, err)
	require.Equal(t, input.StartPoint, point)
	require.Equal(t, id.String(), pb.GetId())
	require.Equal(t, input.Price, pb.GetPrice())
	require.Equal(t, tripv1.TripStatus_TRIP_STATUS_COMPLETED, pb.GetStatus())
	require.True(t, at.Equal(pb.GetStartedAt().AsTime()))
	require.True(t, at.Equal(pb.GetFinishedAt().AsTime()))
	require.True(t, at.Equal(pb.GetLastPositionAt().AsTime()))

	zero := time.Time{}
	input.FinishedAt, input.LastPositionAt = &zero, &zero
	pb = convert.Trip(input)
	require.Nil(t, pb.GetFinishedAt())
	require.Nil(t, pb.GetLastPositionAt())
}

func TestPointRequiresBothCoordinates(t *testing.T) {
	tests := []struct {
		name string
		json string
	}{
		{name: "both absent", json: `{}`},
		{name: "latitude absent", json: `{"longitude":0}`},
		{name: "longitude absent", json: `{"latitude":0}`},
		{name: "latitude null", json: `{"latitude":null,"longitude":0}`},
		{name: "longitude null", json: `{"latitude":0,"longitude":null}`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var coordinates tripv1.Coordinates
			require.NoError(t, protojson.Unmarshal([]byte(tc.json), &coordinates))
			_, err := convert.Point(&coordinates, "coordinates")
			require.ErrorAs(t, err, new(*domain.ValidationError))
		})
	}

	var coordinates tripv1.Coordinates
	require.NoError(t, protojson.Unmarshal([]byte(`{"latitude":0,"longitude":0}`), &coordinates))
	point, err := convert.Point(&coordinates, "coordinates")
	require.NoError(t, err)
	require.Equal(t, domain.Point{}, point)

	position := convert.Position(&domain.Position{Coordinates: point})
	body, err := protojson.Marshal(position.GetCoordinates())
	require.NoError(t, err)
	require.JSONEq(t, `{"latitude":0,"longitude":0}`, string(body))
}
