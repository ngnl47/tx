package fusion

import "errors"

var (
	ErrSaveRequeue                        = errors.New("fusion: requeue changed record")
	ErrTaskBackendNotConfigured           = errors.New("fusion: delayed task backend is not configured")
	ErrTaskHandlerNotConfigured           = errors.New("fusion: delayed task handler is not configured")
	ErrSchedulerContextNotConfigured      = errors.New("fusion: scheduler lifecycle context is not configured")
	ErrDelayTaskDependenciesNotConfigured = errors.New("fusion: delayed task dependencies are not configured")
	ErrStrategyDependenciesNotConfigured  = errors.New("fusion: strategy dependencies are not configured")
	ErrRedisNotConfigured                 = errors.New("fusion: redis change applier is not configured")
	ErrDelayedSaveQueueNotConfigured      = errors.New("fusion: delayed save queue is not configured")
	ErrDelayTaskSubmitterNotConfigured    = errors.New("fusion: delay task submitter is not configured")
)
