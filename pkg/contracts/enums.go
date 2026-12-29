package contracts

import "fmt"

// MessageType enumerates all wire message types defined by V1.0 and the V1.1 bidding extension.
type MessageType string

const (
	MessageRegister         MessageType = "REGISTER"
	MessageRegisterAck      MessageType = "REGISTER_ACK"
	MessageCapabilityReport MessageType = "CAPABILITY_REPORT"
	MessageTaskAssign       MessageType = "TASK_ASSIGN"
	MessageTaskAccepted     MessageType = "TASK_ACCEPTED"
	MessageTaskProgress     MessageType = "TASK_PROGRESS"
	MessageTaskResult       MessageType = "TASK_RESULT"
	MessageError            MessageType = "ERROR"
	MessageHeartbeat        MessageType = "HEARTBEAT"

	// Bidding extension (V1.1).
	MessageTaskAnnounce MessageType = "TASK_ANNOUNCE"
	MessageBid          MessageType = "BID"
	MessageAssign       MessageType = "ASSIGN"
	MessageResult       MessageType = "RESULT"
)

var validMessageTypes = map[MessageType]struct{}{
	MessageRegister:         {},
	MessageRegisterAck:      {},
	MessageCapabilityReport: {},
	MessageTaskAssign:       {},
	MessageTaskAccepted:     {},
	MessageTaskProgress:     {},
	MessageTaskResult:       {},
	MessageError:            {},
	MessageHeartbeat:        {},
	MessageTaskAnnounce:     {},
	MessageBid:              {},
	MessageAssign:           {},
	MessageResult:           {},
}

// ParseMessageType validates and converts a raw message type string.
func ParseMessageType(raw string) (MessageType, error) {
	mt := MessageType(raw)
	if _, ok := validMessageTypes[mt]; !ok {
		return "", fmt.Errorf("unknown message type: %q", raw)
	}
	return mt, nil
}

// IsValid reports whether m is a documented protocol message type.
func (m MessageType) IsValid() bool {
	_, ok := validMessageTypes[m]
	return ok
}

// TaskType identifies the three subtasks that make up one guide-generation run.
type TaskType string

const (
	TaskInstallDependencies TaskType = "INSTALL_DEPENDENCIES"
	TaskMinimalExample      TaskType = "MINIMAL_EXAMPLE"
	TaskCommonIssues        TaskType = "COMMON_ISSUES"
)

// IsValid reports whether t is a supported guide-generation task type.
func (t TaskType) IsValid() bool {
	switch t {
	case TaskInstallDependencies, TaskMinimalExample, TaskCommonIssues:
		return true
	default:
		return false
	}
}

// Preference controls the coordinator's bid scoring weights.
type Preference string

const (
	PreferenceCostFirst       Preference = "cost_first"
	PreferenceCapabilityFirst Preference = "capability_first"
)

// IsValid reports whether p is a known scheduling preference.
func (p Preference) IsValid() bool {
	return p == PreferenceCostFirst || p == PreferenceCapabilityFirst
}

// ParsePreference validates and converts a preference string.
func ParsePreference(raw string) (Preference, error) {
	p := Preference(raw)
	if !p.IsValid() {
		return "", fmt.Errorf("invalid preference %q (must be %q or %q)", raw, PreferenceCostFirst, PreferenceCapabilityFirst)
	}
	return p, nil
}

// ResultStatus represents the completion outcome of a worker subtask.
type ResultStatus string

const (
	ResultSucceeded ResultStatus = "SUCCEEDED"
	ResultPartial   ResultStatus = "PARTIAL"
	ResultFailed    ResultStatus = "FAILED"
)

// IsValid reports whether s is a valid ResultStatus.
func (s ResultStatus) IsValid() bool {
	return s == ResultSucceeded || s == ResultPartial || s == ResultFailed
}
