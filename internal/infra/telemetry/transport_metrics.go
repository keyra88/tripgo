package telemetry

import (
	"go.opentelemetry.io/otel/metric"
)

type TransportMetrics struct {
	RPCServerDuration metric.Float64Histogram
	RPCClientDuration metric.Float64Histogram
	PublishDuration   metric.Float64Histogram
	EventsPublished   metric.Int64Counter
	CommandsConsumed  metric.Int64Counter
}

func NewTransportMetrics(meter metric.Meter) (TransportMetrics, error) {
	var metrics TransportMetrics
	var err error
	seconds := metric.WithUnit("s")
	if metrics.RPCServerDuration, err = meter.Float64Histogram("rpc.server.duration", seconds); err != nil {
		return metrics, err
	}
	if metrics.RPCClientDuration, err = meter.Float64Histogram("rpc.client.duration", seconds); err != nil {
		return metrics, err
	}
	if metrics.PublishDuration, err = meter.Float64Histogram("messaging.publish.duration", seconds); err != nil {
		return metrics, err
	}
	if metrics.EventsPublished, err = meter.Int64Counter("tripgo.events.published", metric.WithUnit("{event}")); err != nil {
		return metrics, err
	}
	metrics.CommandsConsumed, err = meter.Int64Counter("tripgo.commands.consumed", metric.WithUnit("{command}"))
	return metrics, err
}
