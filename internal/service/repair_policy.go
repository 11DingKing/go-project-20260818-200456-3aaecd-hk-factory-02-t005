package service

import "github.com/jmspost/eqms/internal/domain"

// RepairPolicy decides whether a single repair pass on an item succeeds. It is
// injectable so tests can force deterministic failures to exercise the partial
// failure, compensation and resume paths.
type RepairPolicy interface {
	ShouldSucceed(item *domain.RepairItem, fault *domain.Fault) bool
}

// attemptPolicy succeeds once the item's accumulated attempt count reaches the
// fault's required attempts. A fault requiring two attempts therefore fails the
// first execution and succeeds on the retry, modelling a hard repair that needs
// a follow-up pass.
type attemptPolicy struct{}

// NewAttemptPolicy returns the default attempts-based repair policy.
func NewAttemptPolicy() RepairPolicy { return attemptPolicy{} }

func (attemptPolicy) ShouldSucceed(item *domain.RepairItem, fault *domain.Fault) bool {
	return item.AttemptCount >= fault.RequiredAttempts
}

// alwaysSucceedPolicy forces every repair to pass; used in tests that want to
// skip the failure path.
type alwaysSucceedPolicy struct{}

func (alwaysSucceedPolicy) ShouldSucceed(*domain.RepairItem, *domain.Fault) bool { return true }

// alwaysFailPolicy forces every repair to fail; used to test compensation and
// permanent failure handling.
type alwaysFailPolicy struct{}

func (alwaysFailPolicy) ShouldSucceed(*domain.RepairItem, *domain.Fault) bool { return false }
