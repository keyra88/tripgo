package container

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	"github.com/keyra88/tripgo/api"
	"github.com/keyra88/tripgo/internal/config"
	domain "github.com/keyra88/tripgo/internal/domain/trip"
	"github.com/keyra88/tripgo/internal/gateway/push"
	tripgrpc "github.com/keyra88/tripgo/internal/grpc/trip"
	"github.com/keyra88/tripgo/internal/grpc/trip/watchpositions"
	"github.com/keyra88/tripgo/internal/http/domainerror"
	"github.com/keyra88/tripgo/internal/http/middleware"
	triphttp "github.com/keyra88/tripgo/internal/http/trip"
	addpositionhttp "github.com/keyra88/tripgo/internal/http/trip/addposition"
	createhttp "github.com/keyra88/tripgo/internal/http/trip/create"
	finishhttp "github.com/keyra88/tripgo/internal/http/trip/finish"
	gethttp "github.com/keyra88/tripgo/internal/http/trip/get"
	listpositionshttp "github.com/keyra88/tripgo/internal/http/trip/listpositions"
	"github.com/keyra88/tripgo/internal/infra/postgres"
	"github.com/keyra88/tripgo/internal/infra/postgres/transaction"
	"github.com/keyra88/tripgo/internal/infra/resilience"
	"github.com/keyra88/tripgo/internal/infra/telemetry"
	repooutbox "github.com/keyra88/tripgo/internal/repository/outbox"
	repotrip "github.com/keyra88/tripgo/internal/repository/trip"
	addpositionuc "github.com/keyra88/tripgo/internal/usecase/trip/addposition"
	createuc "github.com/keyra88/tripgo/internal/usecase/trip/create"
	finishuc "github.com/keyra88/tripgo/internal/usecase/trip/finish"
	getuc "github.com/keyra88/tripgo/internal/usecase/trip/get"
	listpositionsuc "github.com/keyra88/tripgo/internal/usecase/trip/listpositions"
	"github.com/keyra88/tripgo/internal/usecase/trip/positionstream"
	"github.com/keyra88/tripgo/internal/worker/outbox"
	"github.com/keyra88/tripgo/internal/worker/positions"
)

type Container struct {
	Server          *http.Server
	Pool            *pgxpool.Pool
	Logger          *slog.Logger
	telemetry       *telemetry.Telemetry
	positionChecks  *positions.Pool
	positionStreams *positionstream.Hub
	push            *push.Gateway
	grpc            *grpcServer
	broker          *broker
	outbox          *outbox.Publisher
}

type tripsCreatedRecorder struct {
	counter metric.Int64Counter
}

func (r *tripsCreatedRecorder) IncTripsCreated(ctx context.Context) {
	if r.counter != nil {
		r.counter.Add(ctx, 1)
	}
}

type tripsCompletedRecorder struct {
	counter metric.Int64Counter
}

func (r *tripsCompletedRecorder) IncTripsCompleted(ctx context.Context) {
	if r.counter != nil {
		r.counter.Add(ctx, 1)
	}
}

type positionsSavedRecorder struct {
	counter metric.Int64Counter
}

func (r *positionsSavedRecorder) IncPositionsSaved(ctx context.Context) {
	r.counter.Add(ctx, 1)
}

func New(ctx context.Context, cfg *config.Config) (_ *Container, err error) {
	tel, err := telemetry.Setup(ctx, "trip-service", cfg.ServiceVersion, cfg.LogLevel)
	if err != nil {
		return nil, fmt.Errorf("setup telemetry: %w", err)
	}

	c := &Container{telemetry: tel, Logger: tel.Logger}
	defer func() {
		if err != nil {
			_ = c.close(ctx)
		}
	}()

	pool, err := postgres.NewPool(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect to database: %w", err)
	}
	c.Pool = pool
	meter := otel.Meter("tripgo")
	transportMetrics, err := telemetry.NewTransportMetrics(meter)
	if err != nil {
		return nil, fmt.Errorf("set up transport metrics: %w", err)
	}

	txMgr := transaction.New(pool, cfg.DBQueryTimeout)
	repo := repotrip.New(pool, cfg.DBQueryTimeout)

	retry, err := resilience.NewRetry(cfg.Resilience.Retry, meter, tel.Logger)
	if err != nil {
		return nil, err
	}
	limiter, err := resilience.NewLimiter(cfg.Resilience.RateRPS, cfg.Resilience.RateBurst, meter, tel.Logger)
	if err != nil {
		return nil, err
	}
	breaker, err := resilience.NewBreaker(cfg.Resilience.Breaker, meter)
	if err != nil {
		return nil, err
	}
	pushGateway, err := push.New(cfg.PushGRPCAddr, push.Config{Timeout: cfg.PushRequestTimeout, AttemptTimeout: cfg.Resilience.PushAttemptTimeout, Retry: retry, Limiter: limiter, Breaker: breaker}, transportMetrics.RPCClientDuration)
	if err != nil {
		return nil, err
	}
	c.push = pushGateway
	positionChecks, err := positions.New(repo, pushGateway, positions.Config{
		CheckInterval: cfg.PositionCheckInterval,
		StaleAfter:    cfg.PositionStaleAfter,
		Workers:       cfg.PositionWorkers,
		QueueSize:     cfg.PositionQueueSize,
		PushTimeout:   cfg.PushRequestTimeout,
	}, tel.Logger, meter)
	if err != nil {
		return nil, fmt.Errorf("create position worker pool: %w", err)
	}

	c.positionChecks = positionChecks

	_, _ = tel.RegisterActiveTripsCallback(repo.CountActiveTrips)

	createdRec := &tripsCreatedRecorder{counter: tel.Metrics.TripsCreated}
	completedRec := &tripsCompletedRecorder{counter: tel.Metrics.TripsCompleted}

	positionsRec := &positionsSavedRecorder{counter: tel.Metrics.PositionsSaved}

	createUC := createuc.New(repo, repo, repo, txMgr, createdRec, tel.Logger)
	commandUC := createuc.NewCommand(createUC, repo)
	c.broker, err = newBroker(cfg.Kafka, cfg.Resilience.BrokerAttemptTimeout, retry, meter, transportMetrics, commandUC, tel.Logger)
	if err != nil {
		return nil, err
	}
	getUC := getuc.New(repo, tel.Logger)
	c.positionStreams = positionstream.New(cfg.WatchPositionsBufferSize)
	outboxRepo := repooutbox.New(pool, cfg.DBQueryTimeout)
	c.outbox, err = outbox.New(outboxRepo, txMgr, c.broker.events.Publish, outbox.Config{
		PollInterval: cfg.Resilience.OutboxPollInterval, BatchTimeout: cfg.Resilience.OutboxBatchTimeout,
		BatchSize: cfg.Resilience.OutboxBatchSize, Backoff: cfg.Resilience.Retry,
	}, meter, tel.Logger)
	if err != nil {
		return nil, err
	}
	finishUC := finishuc.New(repo, repo, outboxRepo, txMgr, positionChecks, completedRec, tel.Logger)
	finishTrip := c.positionStreams.WithFinishedTrips(finishUC.Execute)
	addPositionUC := addpositionuc.New(repo, txMgr, positionChecks, positionsRec, time.Now)
	addPosition := c.positionStreams.WithSavedPositions(addPositionUC.Execute)
	listPositionsUC := listpositionsuc.New(repo)

	c.grpc = newGRPCServer(cfg.GRPCAddr, tripgrpc.Usecases{
		Create: createUC.Execute, Get: getUC.Execute, Finish: finishTrip.Execute,
		AddPosition: addPosition.Execute, ListPositions: listPositionsUC.Execute,
		WatchPositions: watchpositions.New(c.positionStreams, getUC.Execute, cfg.WatchPositionsDrainTimeout),
	}, transportMetrics.RPCServerDuration, tel.Logger)

	createH := createhttp.New(createUC, tel.Logger)
	getH := gethttp.New(getUC, cfg.DBQueryTimeout, tel.Logger)
	finishH := finishhttp.New(finishTrip, tel.Logger)
	addPositionH := addpositionhttp.New(addPosition, tel.Logger)
	listPositionsH := listpositionshttp.New(listPositionsUC, tel.Logger)
	serverH := triphttp.NewServer(createH, getH, finishH, addPositionH, listPositionsH, pool, cfg.DBQueryTimeout)

	r := chi.NewRouter()

	r.Use(middleware.Recoverer(tel.Logger))
	r.Use(middleware.Tracing("trip-service"))
	r.Use(middleware.Logging(tel.Logger))
	r.Use(middleware.Metrics(&middleware.HTTPMetrics{
		Duration:       tel.Metrics.HTTPDuration,
		ActiveRequests: tel.Metrics.HTTPActiveRequests,
	}))

	api.HandlerWithOptions(serverH, api.ChiServerOptions{
		BaseRouter: r,
		ErrorHandlerFunc: func(w http.ResponseWriter, req *http.Request, err error) {
			domainerror.Write(w, req, fmt.Errorf("%w: %s", domain.ErrInvalidRequest, err.Error()))
		},
	})

	c.Server = &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           r,
		ReadTimeout:       cfg.HTTPReadTimeout,
		ReadHeaderTimeout: cfg.HTTPReadHeaderTimeout,
		WriteTimeout:      cfg.HTTPWriteTimeout,
		IdleTimeout:       cfg.HTTPIdleTimeout,
	}

	return c, nil
}
