package redisqueue

import (
	"context"
	"log/slog"

	"github.com/ASG-Digital/rr-redis-queue/queue"
	"github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/roadrunner-server/endure/v2/dep"
	"github.com/roadrunner-server/errors"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

const (
	pluginName       string = "redisqueue"
	masterPluginName string = "jobs"
)

var _ jobs.Constructor = (*Plugin)(nil)

type Plugin struct {
	log    *slog.Logger
	cfg    Configurer
	tracer *sdktrace.TracerProvider
}

type Configurer interface {
	UnmarshalKey(name string, out any) error
	Has(name string) bool
}

type Logger interface {
	NamedLogger(name string) *slog.Logger
}

type Tracer interface {
	Tracer() *sdktrace.TracerProvider
}

func (p *Plugin) Init(log Logger, cfg Configurer) error {
	if !cfg.Has(masterPluginName) || !cfg.Has(pluginName) {
		return errors.E(errors.Disabled)
	}

	p.log = log.NamedLogger(pluginName)
	p.cfg = cfg

	return nil
}

func (p *Plugin) Name() string {
	return pluginName
}

func (p *Plugin) Collects() []*dep.In {
	return []*dep.In{
		dep.Fits(func(pp any) {
			p.tracer = pp.(Tracer).Tracer()
		}, (*Tracer)(nil)),
	}
}

func (p *Plugin) DriverFromConfig(_ context.Context, configKey string, priorityQueue jobs.Queue, pipeline jobs.Pipeline) (jobs.Driver, error) {
	return queue.FromConfig(p.tracer, configKey, pipeline, p.log, p.cfg, priorityQueue)
}

func (p *Plugin) DriverFromPipeline(_ context.Context, pipe jobs.Pipeline, priorityQueue jobs.Queue) (jobs.Driver, error) {
	return queue.FromPipeline(p.tracer, pipe, p.log, p.cfg, priorityQueue)
}
