package fusion

import (
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/storage"
)

// DefaultDirtyTTL 是 Fusion 脏热数据等待 Mongo 确认回写时的默认安全 TTL。
const DefaultDirtyTTL = 30 * 24 * time.Hour

// Config 配置 Fusion 热数据生命周期。
type Config struct {
	// DirtyNamespace 非空时宿主启用同槽索引。同一数据集的读写者和调度器必须一致。
	DirtyNamespace string
	// DirtyTTL 是 Redis 热文档和生命周期版本键在异常流程下的兜底存活时间；0 使用框架默认值。
	DirtyTTL time.Duration
}

// EffectiveDirtyTTL 返回应用默认值后的脏热数据 TTL。
func (config Config) EffectiveDirtyTTL() time.Duration {
	if config.DirtyTTL == 0 {
		return DefaultDirtyTTL
	}
	return config.DirtyTTL
}

func (config Config) validateDirtyTTL() (time.Duration, error) {
	dirtyTTL := config.EffectiveDirtyTTL()
	if err := storage.ValidateExpiringTTL(dirtyTTL); err != nil {
		return 0, fmt.Errorf("fusion: dirty TTL: %w", err)
	}
	return dirtyTTL, nil
}

// DirtyTTLFor 返回单根写入使用的安全期限，覆盖保存和清洁数据的过期窗口。
func (config Config) DirtyTTLFor(spec meta.TypeSpec) (time.Duration, error) {
	ttl, err := config.validateDirtyTTL()
	if err != nil {
		return 0, err
	}
	return ttl, validateDirtyTTLForType(ttl, spec)
}

// BackfillTTLFor 为干净回填选择清洁期限，未指定时保留有限兜底期限。
func (config Config) BackfillTTLFor(spec meta.TypeSpec) (time.Duration, error) {
	ttl := spec.Storage.DelayDelete.Duration
	if ttl <= 0 {
		return config.DirtyTTLFor(spec)
	}
	if err := storage.ValidateExpiringTTL(ttl); err != nil {
		return 0, fmt.Errorf("fusion: redis backfill TTL: %w", err)
	}
	return ttl, nil
}

// Validate 在 Fusion 创建外部资源前校验脏热数据 TTL 与所有持久化类型的时间窗口。
func (config Config) Validate(types meta.TypeRegistry) error {
	dirtyTTL, err := config.validateDirtyTTL()
	if err != nil {
		return err
	}
	if isNilFusionDependency(types) {
		return fmt.Errorf("fusion: type registry is required")
	}
	specs := append([]meta.TypeSpec(nil), types.TypeSpecs()...)
	sort.Slice(specs, func(i, j int) bool {
		return specs[i].Type.Ref.FullName < specs[j].Type.Ref.FullName
	})
	var result error
	for _, spec := range specs {
		result = errors.Join(result, validateDirtyTTLForType(dirtyTTL, spec))
	}
	return result
}

func validateDirtyTTLForType(dirtyTTL time.Duration, spec meta.TypeSpec) error {
	if spec.Storage.Mode != meta.StorageModeFusion {
		return nil
	}
	var result error
	delayDelete := spec.Storage.DelayDelete.Duration
	if delaySave := spec.Storage.DelaySave.Duration; dirtyTTL <= delaySave {
		result = errors.Join(result, fmt.Errorf(
			"fusion: dirty TTL %s must be greater than %s delaySaveTime %s",
			dirtyTTL,
			typeSpecName(spec),
			delaySave,
		))
	}
	if dirtyTTL <= delayDelete {
		result = errors.Join(result, fmt.Errorf(
			"fusion: dirty TTL %s must be greater than %s delayDelTime %s",
			dirtyTTL,
			typeSpecName(spec),
			delayDelete,
		))
	}
	return result
}

func typeSpecName(spec meta.TypeSpec) string {
	if spec.Type.Ref.FullName != "" {
		return spec.Type.Ref.FullName
	}
	if spec.Type.Ref.Name != "" {
		return spec.Type.Ref.Name
	}
	return "<unknown>"
}
