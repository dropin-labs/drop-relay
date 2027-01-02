package buffer

import (
	"fmt"

	"github.com/dropin-labs/drop-relay/internal/config"
)

// NewBuffer constructs the appropriate buffer engine based on configuration.
func NewBuffer(cfg *config.Config) (Buffer, error) {
	switch cfg.BufferType {
	case "redis":
		return NewRedisBufferWithOptions(cfg.RedisURL, cfg.RedisStream, cfg.RedisGroup, RedisBufferOptions{
			ReadyCapacity:          cfg.BufferCapacity,
			ScheduledCapacity:      cfg.ScheduledCapacity,
			MaxAttempts:            cfg.MaxDeliveryAttempts,
			MaxMessageSize:         cfg.MaxMessageSize,
			MaxBufferBytes:         cfg.RedisMaxBufferBytes,
			MaxScheduledBytes:      cfg.RedisMaxScheduledBytes,
			MaxDLQBytes:            cfg.RedisMaxDLQBytes,
			DLQMaxEntries:          cfg.RedisDLQMaxEntries,
			ClaimMinIdle:           cfg.RedisClaimMinIdle,
			PromoteInterval:        cfg.RedisPromoteInterval,
			PromoteBatchSize:       cfg.RedisPromoteBatchSize,
			MaxDeliveries:          cfg.RedisMaxDeliveries,
			ClusterMode:            cfg.RedisClusterMode,
			ExternalConfigVerified: cfg.RedisExternalConfigVerified,
		})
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
