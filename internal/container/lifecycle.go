package container

import (
	"context"
	"errors"
	"fmt"
)

func (c *Container) Start(ctx context.Context) <-chan error {
	c.positionChecks.Start(ctx)
	c.broker.start(ctx)
	c.outbox.Start(ctx)

	serverErr := make(chan error, 2)
	go func() { serverErr <- c.Server.ListenAndServe() }()
	go func() { serverErr <- c.grpc.serve(ctx) }()
	return serverErr
}

func (c *Container) Shutdown(ctx context.Context) error {
	if c.broker.stop != nil {
		c.broker.stop()
	}

	c.positionStreams.Shutdown()
	grpcDone := make(chan error, 1)
	go func() { grpcDone <- c.grpc.shutdown(ctx) }()

	var errs error
	if err := c.Server.Shutdown(ctx); err != nil {
		errs = errors.Join(errs, fmt.Errorf("http server shutdown: %w", err))
	}
	if err := <-grpcDone; err != nil {
		errs = errors.Join(errs, fmt.Errorf("gRPC server shutdown: %w", err))
	}
	if err := c.positionChecks.Shutdown(ctx); err != nil {
		errs = errors.Join(errs, fmt.Errorf("position worker pool shutdown: %w", err))
	}
	if err := c.outbox.Shutdown(ctx); err != nil {
		errs = errors.Join(errs, fmt.Errorf("outbox publisher shutdown: %w", err))
	}
	if err := c.broker.wait(ctx); err != nil {
		errs = errors.Join(errs, fmt.Errorf("shut down Kafka consumer: %w", err))
	}
	if ctx.Err() != nil {
		return errs
	}
	return errors.Join(errs, c.close(ctx))
}

func (c *Container) close(ctx context.Context) error {
	if c.broker != nil {
		c.broker.close()
	}
	var err error
	if c.push != nil {
		err = c.push.Close()
	}
	err = errors.Join(err, c.telemetry.Shutdown(ctx))
	if c.Pool != nil {
		c.Pool.Close()
	}
	return err
}
