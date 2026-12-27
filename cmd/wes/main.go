// Command wes is the composition root: it wires config from env into
// adapters, use cases, and the HTTP router, then serves.
//
// It runs ONLY on a real Postgres and a real Kafka (ADR-0044): DATABASE_URL,
// KAFKA_BROKERS, KAFKA_CONSUMER_GROUP, PRODUCT_CLASSIFICATION_CONSUMER_GROUP and
// REPLENISHMENT_CONSUMER_GROUP are mandatory and a missing one is a boot error
// that names it, before the listener binds. There is no in-memory mode, no log
// sink, no optional relay and no consumer that is off by default.
//
// The package is split by concern: config.go (env + logger helpers),
// catalogue.go, repositories.go, publisher.go, handlers.go, housekeeper.go,
// flowsampler.go and serving.go (server lifecycle + graceful shutdown). main.go only
// sequences them -- startup order here is also the reverse of teardown.
package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/claudioed/wes-work-planning/internal/application/errdesc"

	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/telemetry"
	"github.com/claudioed/wes-work-planning/internal/automationenv"
)

// serviceName is this service's identity in OTel resource attributes and
// span/metric scopes; OTEL_SERVICE_NAME can override it.
const serviceName = "wes-work-planning"

func main() {
	if err := run(context.Background()); err != nil {
		slog.Error("service exited with error", "error", errdesc.Safe(err))
		os.Exit(1)
	}
}

// run boots the service and serves until SIGINT/SIGTERM, a component failure
// or the cancellation of ctx (what an in-process integration test uses to stop
// the real entry point), then drains.
func run(ctx context.Context) error {
	logger := newLogger(getenv("LOG_LEVEL", "info"))
	slog.SetDefault(logger)

	cfg := loadConfig()
	// Every mandatory variable is checked BEFORE anything dials or binds, so a
	// misconfigured pod fails at once with an error naming the variable.
	classificationCfg := loadClassificationConfig(cfg.kafkaBrokers)
	replenishmentCfg := loadReplenishmentConfig(cfg.kafkaBrokers)
	packViewCfg := loadPackViewConfig(cfg.kafkaBrokers)
	if err := validateBootConfig(cfg, classificationCfg, replenishmentCfg, packViewCfg); err != nil {
		return err
	}
	automationCfg, err := automationenv.Load(os.Getenv, cfg.kafkaBrokers)
	if err != nil {
		return err
	}
	pickSource, countCfg, err := loadOptInModes(cfg.kafkaBrokers)
	if err != nil {
		return err
	}

	stopTelemetry, err := setupTelemetry(cfg.otelServiceName, logger)
	if err != nil {
		return err
	}
	defer stopTelemetry()

	// catalogueConsumerCtx/cancelCatalogueConsumer are declared here
	// because the Kafka catalogue source needs its own Run goroutine
	// started BEFORE WaitReady is called inside wireCatalogue --
	// otherwise nothing would ever be consuming messages while this
	// process waits, guaranteeing a deadlock until WaitReadyTimeout.
	catalogueConsumerCtx, cancelCatalogueConsumer := context.WithCancel(context.Background())
	defer cancelCatalogueConsumer()

	catalogue, kafkaCatalogue, err := wireCatalogue(cfg.kafkaBrokers, catalogueConsumerCtx, logger)
	if err != nil {
		return err
	}

	repos, err := wireRepositories(cfg.databaseURL, cfg.migrationsDatabaseURL, cfg.migrationsPath, logger)
	if err != nil {
		return err
	}
	defer repos.pgPool.Close()

	classification, err := buildClassification(classificationCfg, repos.pgPool, logger)
	if err != nil {
		return err
	}

	replenishment, err := buildReplenishment(replenishmentCfg, logger)
	if err != nil {
		return err
	}
	logPackView(logger, packViewCfg.groupID)

	publisher, relay, stopPublisher, err := wireEventPublisher(logger, cfg.kafkaBrokers, repos.workUnits, classification.lookup, repos.pgPool)
	if err != nil {
		return err
	}
	defer stopPublisher()

	flowSampler, err := buildFlowSampler(loadFlowSamplerConfig(), repos, publisher, catalogue, logger)
	if err != nil {
		return err
	}

	return newServing(servingDeps{
		cfg:                     cfg,
		logger:                  logger,
		repos:                   repos,
		publisher:               publisher,
		relay:                   relay,
		catalogue:               catalogue,
		kafkaCatalogue:          kafkaCatalogue,
		cancelCatalogueConsumer: cancelCatalogueConsumer,
		classification:          classification,
		replenishment:           replenishment,
		automation:              automationCfg,
		pickSource:              pickSource,
		count:                   countCfg,
		packViewGroupID:         packViewCfg.groupID,
		flowSampler:             flowSampler,
		backlogPublisher:        buildBacklogPublisher(loadPathBacklogConfig(), repos, publisher, logger),
	}).run(ctx)
}

// validateBootConfig runs every environment check of the real-wiring rule
// (ADR-0044) and returns the first error, which names the offending variable.
func validateBootConfig(cfg appConfig, classification classificationConfig, replenishment replenishmentConfig, packView packViewConfig) error {
	if err := cfg.validate(); err != nil {
		return err
	}
	if _, err := classification.validate(); err != nil {
		return err
	}
	if err := replenishment.validate(); err != nil {
		return err
	}
	return packView.validate()
}

// setupTelemetry starts the OTel pipeline and returns the func that
// flushes it at exit.
func setupTelemetry(otelServiceName string, logger *slog.Logger) (stop func(), err error) {
	shutdown, err := telemetry.Setup(
		context.Background(),
		otelServiceName,
		getenv("SERVICE_VERSION", telemetry.DefaultServiceVersion),
		getenv("OTEL_EXPORTER_OTLP_ENDPOINT", telemetry.DefaultEndpoint),
	)
	if err != nil {
		return nil, err
	}
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		// A failed final flush means the Collector was unreachable, not that
		// the service failed — log it and let the process exit cleanly.
		if err := shutdown(ctx); err != nil {
			logger.Warn("telemetry shutdown did not flush cleanly", "error", errdesc.Safe(err))
		}
	}, nil
}
