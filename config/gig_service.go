package config

import "time"

// GigServiceConfig defines the outbound gRPC target for gig-service.
type GigServiceConfig struct {
	Address                   string        `env:"ADDRESS,required"`
	OrderStartSnapshotTimeout time.Duration `env:"ORDER_START_SNAPSHOT_TIMEOUT" envDefault:"200ms"`
}
