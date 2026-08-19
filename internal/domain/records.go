package domain

import "time"

// AuditAction enumerates the auditable business actions.
type AuditAction string

const (
	AuditFaultRegister  AuditAction = "fault.register"
	AuditFaultModify    AuditAction = "fault.modify"
	AuditBatchCreate    AuditAction = "batch.create"
	AuditBatchReview    AuditAction = "batch.review"
	AuditBatchPause     AuditAction = "batch.pause"
	AuditBatchResume    AuditAction = "batch.resume"
	AuditBatchRevoke    AuditAction = "batch.revoke"
	AuditDispatch       AuditAction = "dispatch.send"
	AuditDispatchRevoke AuditAction = "dispatch.revoke"
	AuditRepair         AuditAction = "repair.execute"
	AuditAccept         AuditAction = "acceptance.accept"
	AuditClosure        AuditAction = "closure.close"
	AuditOverdue        AuditAction = "overdue.mark"
	AuditCapacityReset  AuditAction = "team.capacity_reset"
)

// AuditLog records who did what to which entity and when.
type AuditLog struct {
	ID         string
	ActorID    string
	Action     AuditAction
	EntityType string
	EntityID   string
	Detail     string
	CreatedAt  time.Time
}

// EventType enumerates the kinds of stream events pushed to the duty room.
type EventType string

const (
	EventFaultRegistered EventType = "fault.registered"
	EventFaultModified   EventType = "fault.modified"
	EventBatchCreated    EventType = "batch.created"
	EventBatchReviewed   EventType = "batch.reviewed"
	EventDispatched      EventType = "item.dispatched"
	EventQueued          EventType = "item.queued"
	EventRepairProgress  EventType = "repair.progress"
	EventRepairFailed    EventType = "repair.failed"
	EventAccepted        EventType = "item.accepted"
	EventRejected        EventType = "item.rejected"
	EventBatchClosed     EventType = "batch.closed"
	EventBatchPaused     EventType = "batch.paused"
	EventBatchResumed    EventType = "batch.resumed"
	EventDispatchRevoked EventType = "dispatch.revoked"
	EventOverdue         EventType = "fault.overdue"
)

// StreamEvent is one record in the append-only event stream used for SSE push
// and position-based replay.
type StreamEvent struct {
	Seq        int64
	EventType  EventType
	EntityType string
	EntityID   string
	Payload    string
	CreatedAt  time.Time
}

// Page is a generic pagination envelope with offset/cursor boundaries.
type Page[T any] struct {
	Items    []T   `json:"items"`
	Page     int   `json:"page"`
	PageSize int   `json:"page_size"`
	Total    int64 `json:"total"`
	HasMore  bool  `json:"has_more"`
}

// PageQuery holds validated pagination parameters.
type PageQuery struct {
	Page     int
	PageSize int
}

// Offset returns the SQL offset for the query.
func (q PageQuery) Offset() int {
	if q.Page < 1 {
		return 0
	}
	return (q.Page - 1) * q.PageSize
}

// NormalizePageQuery clamps page and page size to safe bounds.
func NormalizePageQuery(page, pageSize int) PageQuery {
	if page < 1 {
		page = 1
	}
	if pageSize < 1 {
		pageSize = 20
	}
	if pageSize > 100 {
		pageSize = 100
	}
	return PageQuery{Page: page, PageSize: pageSize}
}

// FailureStatus tracks a dead-lettered background task.
type FailureStatus string

const (
	FailureDead    FailureStatus = "dead"
	FailureRetried FailureStatus = "retried"
)

// TaskType enumerates background task kinds that can dead-letter.
type TaskType string

const (
	TaskDispatchQueue TaskType = "dispatch_queue"
	TaskOverdueDetect TaskType = "overdue_detect"
	TaskCapacityReset TaskType = "capacity_reset"
)

// PermanentFailure is a task that exhausted its retry budget and is awaiting
// manual re-queue. It is persisted so restarts never lose it.
type PermanentFailure struct {
	ID           string
	TaskType     TaskType
	EntityID     string
	AttemptCount int
	LastError    string
	Status       FailureStatus
	NextRetryAt  *time.Time
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// LedgerEntry is a joined view of a repair item with its batch, fault and team
// for the duty-room reconciliation ledger.
type LedgerEntry struct {
	ItemID       string     `json:"item_id"`
	BatchID      string     `json:"batch_id"`
	PlanName     string     `json:"plan_name"`
	BatchStatus  string     `json:"batch_status"`
	DeviceID     string     `json:"device_id"`
	DeviceName   string     `json:"device_name"`
	Severity     string     `json:"severity"`
	ItemStatus   string     `json:"item_status"`
	TeamID       string     `json:"team_id"`
	TeamName     string     `json:"team_name"`
	RepairOrder  int        `json:"repair_order"`
	AttemptCount int        `json:"attempt_count"`
	Overdue      bool       `json:"overdue"`
	DeadlineAt   *time.Time `json:"deadline_at,omitempty"`
	CreatedAt    time.Time  `json:"created_at"`
	UpdatedAt    time.Time  `json:"updated_at"`
}
