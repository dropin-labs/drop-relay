package buffer

import (
	"fmt"

	"github.com/dropin-labs/drop-relay/internal/config"
)

// NewBuffer constructs the appropriate buffer engine based on configuration.
func NewBuffer(cfg *config.Config) (Buffer, error) {
	switch cfg.BufferType {
	case "redis":
		return NewRedisBuffer(cfg.RedisURL, cfg.RedisStream, cfg.RedisGroup)
	case "disk", "":
		return NewDiskBufferWithOptions(cfg.SpoolDir, DiskBufferOptions{
			ReadyCapacity:     cfg.BufferCapacity,
			ScheduledCapacity: cfg.ScheduledCapacity,
			MaxAttempts:       cfg.MaxDeliveryAttempts,
		})
	case "memory":
		return NewMemoryBufferWithOptions(MemoryBufferOptions{
			ReadyCapacity:     cfg.BufferCapacity,
			ScheduledCapacity: cfg.ScheduledCapacity,
			MaxAttempts:       cfg.MaxDeliveryAttempts,
		}), nil
	default:
		return nil, fmt.Errorf("unsupported buffer type: %s (valid options: disk, memory, redis)", cfg.BufferType)
	}
}
