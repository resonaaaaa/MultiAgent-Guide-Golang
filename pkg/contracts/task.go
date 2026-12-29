package contracts

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
)

var commitSHARegex = regexp.MustCompile(`^[0-9a-f]{40}$`)

// IsValidCommitSHA reports whether sha is a 40-character lowercase hex SHA-1.
func IsValidCommitSHA(sha string) bool {
	return commitSHARegex.MatchString(sha)
}

// Subtask is one unit of work announced to all workers for bidding.
type Subtask struct {
	SubtaskID          string         `json:"subtask_id"`
	TaskType           TaskType       `json:"task_type"`
	Description        string         `json:"description"`
	MaterialScope      []string       `json:"material_scope"`
	OutputRequirements map[string]any `json:"output_requirements"`
	TimeoutSeconds     int            `json:"timeout_seconds"`
}

// MarshalJSON ensures empty slices/maps encode as [] / {} and defaults timeout_seconds.
func (s Subtask) MarshalJSON() ([]byte, error) {
	type alias Subtask
	out := alias(s)
	if out.MaterialScope == nil {
		out.MaterialScope = []string{}
	}
	if out.OutputRequirements == nil {
		out.OutputRequirements = map[string]any{}
	}
	if out.TimeoutSeconds == 0 {
		out.TimeoutSeconds = 120
	}
	return json.Marshal(out)
}

// UnmarshalJSON applies defaults compatible with the Python Pydantic Subtask model.
func (s *Subtask) UnmarshalJSON(data []byte) error {
	type rawSubtask struct {
		SubtaskID          *string         `json:"subtask_id"`
		TaskType           *TaskType       `json:"task_type"`
		Description        *string         `json:"description"`
		MaterialScope      *[]string       `json:"material_scope"`
		OutputRequirements *map[string]any `json:"output_requirements"`
		TimeoutSeconds     *int            `json:"timeout_seconds"`
	}
	var raw rawSubtask
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if raw.SubtaskID == nil || raw.TaskType == nil {
		return errors.New("subtask requires subtask_id and task_type")
	}
	out := Subtask{
		SubtaskID:          *raw.SubtaskID,
		TaskType:           *raw.TaskType,
		MaterialScope:      []string{},
		OutputRequirements: map[string]any{},
		TimeoutSeconds:     120,
	}
	if raw.Description != nil {
		out.Description = *raw.Description
	}
	if raw.MaterialScope != nil && *raw.MaterialScope != nil {
		out.MaterialScope = *raw.MaterialScope
	}
	if raw.OutputRequirements != nil && *raw.OutputRequirements != nil {
		out.OutputRequirements = *raw.OutputRequirements
	}
	if raw.TimeoutSeconds != nil {
		out.TimeoutSeconds = *raw.TimeoutSeconds
	}
	if err := out.Validate(); err != nil {
		return err
	}
	*s = out
	return nil
}

// Validate validates Subtask invariants.
func (s Subtask) Validate() error {
	if s.SubtaskID == "" {
		return errors.New("subtask_id must not be empty")
	}
	if !s.TaskType.IsValid() {
		return fmt.Errorf("invalid task_type %q", s.TaskType)
	}
	if s.TimeoutSeconds <= 0 {
		return errors.New("timeout_seconds must be greater than 0")
	}
	return nil
}

// TaskAnnouncement is the payload of TASK_ANNOUNCE (Coordinator -> every worker).
type TaskAnnouncement struct {
	TaskID        string             `json:"task_id"`
	RepositoryURL string             `json:"repository_url"`
	RepositoryRef *string            `json:"repository_ref"`
	Preference    *Preference        `json:"preference"`
	Weights       map[string]float64 `json:"weights"`
	BidWindowMs   int                `json:"bid_window_ms"`
	Subtasks      []Subtask          `json:"subtasks"`
}

// MarshalJSON ensures subtasks encodes as [] instead of null.
func (a TaskAnnouncement) MarshalJSON() ([]byte, error) {
	type alias TaskAnnouncement
	out := alias(a)
	if out.Subtasks == nil {
		out.Subtasks = []Subtask{}
	}
	return json.Marshal(out)
}

// UnmarshalJSON applies Pydantic-compatible defaults and validates fields.
func (a *TaskAnnouncement) UnmarshalJSON(data []byte) error {
	type rawAnn struct {
		TaskID        *string            `json:"task_id"`
		RepositoryURL *string            `json:"repository_url"`
		RepositoryRef *string            `json:"repository_ref"`
		Preference    *Preference        `json:"preference"`
		Weights       map[string]float64 `json:"weights"`
		BidWindowMs   *int               `json:"bid_window_ms"`
		Subtasks      *[]Subtask         `json:"subtasks"`
	}
	var raw rawAnn
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if raw.TaskID == nil || raw.RepositoryURL == nil || raw.Subtasks == nil {
		return errors.New("task announcement requires task_id, repository_url and subtasks")
	}
	bidWindow := 5000
	if raw.BidWindowMs != nil {
		bidWindow = *raw.BidWindowMs
	}
	out := TaskAnnouncement{
		TaskID:        *raw.TaskID,
		RepositoryURL: *raw.RepositoryURL,
		RepositoryRef: raw.RepositoryRef,
		Preference:    raw.Preference,
		Weights:       raw.Weights,
		BidWindowMs:   bidWindow,
		Subtasks:      *raw.Subtasks,
	}
	if err := out.Validate(); err != nil {
		return err
	}
	*a = out
	return nil
}

// Validate validates TaskAnnouncement invariants.
func (a TaskAnnouncement) Validate() error {
	if a.TaskID == "" {
		return errors.New("task_id must not be empty")
	}
	if a.RepositoryURL == "" {
		return errors.New("repository_url must not be empty")
	}
	if a.Preference != nil && !a.Preference.IsValid() {
		return fmt.Errorf("invalid preference %q", *a.Preference)
	}
	if a.BidWindowMs < 0 {
		return errors.New("bid_window_ms must be >= 0")
	}
	if len(a.Subtasks) == 0 {
		return errors.New("subtasks must not be empty")
	}
	for i, st := range a.Subtasks {
		if err := st.Validate(); err != nil {
			return fmt.Errorf("subtasks[%d]: %w", i, err)
		}
	}
	return nil
}

// Bid is the payload of BID. Scores and quotes use the same 0-100 scale.
type Bid struct {
	SubtaskID       string  `json:"subtask_id"`
	CapabilityScore float64 `json:"capability_score"`
	Quote           float64 `json:"quote"`
}

// UnmarshalJSON enforces required fields and numeric ranges.
func (b *Bid) UnmarshalJSON(data []byte) error {
	type rawBid struct {
		SubtaskID       *string  `json:"subtask_id"`
		CapabilityScore *float64 `json:"capability_score"`
		Quote           *float64 `json:"quote"`
	}
	var raw rawBid
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if raw.SubtaskID == nil || raw.CapabilityScore == nil || raw.Quote == nil {
		return errors.New("bid requires subtask_id, capability_score and quote")
	}
	out := Bid{
		SubtaskID:       *raw.SubtaskID,
		CapabilityScore: *raw.CapabilityScore,
		Quote:           *raw.Quote,
	}
	if err := out.Validate(); err != nil {
		return err
	}
	*b = out
	return nil
}

// Validate validates Bid ranges.
func (b Bid) Validate() error {
	if b.SubtaskID == "" {
		return errors.New("subtask_id must not be empty")
	}
	if math.IsNaN(b.CapabilityScore) || math.IsInf(b.CapabilityScore, 0) || b.CapabilityScore < 0 || b.CapabilityScore > 100 {
		return errors.New("capability_score must be in [0, 100]")
	}
	if math.IsNaN(b.Quote) || math.IsInf(b.Quote, 0) || b.Quote < 0 || b.Quote > 100 {
		return errors.New("quote must be in [0, 100]")
	}
	return nil
}

// TaskAssignment is the payload of ASSIGN (Coordinator -> winning worker).
type TaskAssignment struct {
	TaskID             string         `json:"task_id"`
	SubtaskID          string         `json:"subtask_id"`
	TaskType           TaskType       `json:"task_type"`
	Description        string         `json:"description"`
	RepositoryURL      string         `json:"repository_url"`
	CommitSHA          string         `json:"commit_sha"`
	MaterialScope      []string       `json:"material_scope"`
	OutputRequirements map[string]any `json:"output_requirements"`
	TimeoutSeconds     int            `json:"timeout_seconds"`
}

// MarshalJSON ensures empty slices/maps encode as [] / {} and defaults timeout_seconds.
func (a TaskAssignment) MarshalJSON() ([]byte, error) {
	type alias TaskAssignment
	out := alias(a)
	if out.MaterialScope == nil {
		out.MaterialScope = []string{}
	}
	if out.OutputRequirements == nil {
		out.OutputRequirements = map[string]any{}
	}
	if out.TimeoutSeconds == 0 {
		out.TimeoutSeconds = 120
	}
	return json.Marshal(out)
}

// UnmarshalJSON enforces required fields and validates the assignment.
func (a *TaskAssignment) UnmarshalJSON(data []byte) error {
	type rawAssign struct {
		TaskID             *string         `json:"task_id"`
		SubtaskID          *string         `json:"subtask_id"`
		TaskType           *TaskType       `json:"task_type"`
		Description        *string         `json:"description"`
		RepositoryURL      *string         `json:"repository_url"`
		CommitSHA          *string         `json:"commit_sha"`
		MaterialScope      *[]string       `json:"material_scope"`
		OutputRequirements *map[string]any `json:"output_requirements"`
		TimeoutSeconds     *int            `json:"timeout_seconds"`
	}
	var raw rawAssign
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if raw.TaskID == nil || raw.SubtaskID == nil || raw.TaskType == nil || raw.RepositoryURL == nil || raw.CommitSHA == nil {
		return errors.New("assignment requires task_id, subtask_id, task_type, repository_url and commit_sha")
	}
	out := TaskAssignment{
		TaskID:             *raw.TaskID,
		SubtaskID:          *raw.SubtaskID,
		TaskType:           *raw.TaskType,
		RepositoryURL:      *raw.RepositoryURL,
		CommitSHA:          *raw.CommitSHA,
		MaterialScope:      []string{},
		OutputRequirements: map[string]any{},
		TimeoutSeconds:     120,
	}
	if raw.Description != nil {
		out.Description = *raw.Description
	}
	if raw.MaterialScope != nil && *raw.MaterialScope != nil {
		out.MaterialScope = *raw.MaterialScope
	}
	if raw.OutputRequirements != nil && *raw.OutputRequirements != nil {
		out.OutputRequirements = *raw.OutputRequirements
	}
	if raw.TimeoutSeconds != nil {
		out.TimeoutSeconds = *raw.TimeoutSeconds
	}
	if err := out.Validate(); err != nil {
		return err
	}
	*a = out
	return nil
}

// Validate validates TaskAssignment invariants.
func (a TaskAssignment) Validate() error {
	if a.TaskID == "" {
		return errors.New("task_id must not be empty")
	}
	if a.SubtaskID == "" {
		return errors.New("subtask_id must not be empty")
	}
	if !a.TaskType.IsValid() {
		return fmt.Errorf("invalid task_type %q", a.TaskType)
	}
	if a.RepositoryURL == "" {
		return errors.New("repository_url must not be empty")
	}
	if !IsValidCommitSHA(a.CommitSHA) {
		return errors.New("commit_sha must be a 40-character lowercase hex SHA")
	}
	if a.TimeoutSeconds <= 0 {
		return errors.New("timeout_seconds must be greater than 0")
	}
	return nil
}
