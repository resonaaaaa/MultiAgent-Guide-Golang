package contracts

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
)

// TaskError describes why a worker subtask failed.
type TaskError struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

// Validate ensures TaskError has a non-empty code.
func (e TaskError) Validate() error {
	if e.Code == "" {
		return errors.New("error code must not be empty")
	}
	return nil
}

// Finding is one Chinese conclusion returned by a worker.
type Finding struct {
	ID        string   `json:"id"`
	Text      string   `json:"text"`
	SourceIDs []string `json:"source_ids"`
}

// MarshalJSON ensures SourceIDs always encodes as [] instead of null.
func (f Finding) MarshalJSON() ([]byte, error) {
	type alias Finding
	out := alias(f)
	if out.SourceIDs == nil {
		out.SourceIDs = []string{}
	}
	return json.Marshal(out)
}

// UnmarshalJSON enforces required Finding fields.
func (f *Finding) UnmarshalJSON(data []byte) error {
	type rawFinding struct {
		ID        *string   `json:"id"`
		Text      *string   `json:"text"`
		SourceIDs *[]string `json:"source_ids"`
	}
	var raw rawFinding
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if raw.ID == nil || raw.Text == nil {
		return errors.New("finding requires id and text")
	}
	out := Finding{
		ID:        *raw.ID,
		Text:      *raw.Text,
		SourceIDs: []string{},
	}
	if raw.SourceIDs != nil && *raw.SourceIDs != nil {
		out.SourceIDs = *raw.SourceIDs
	}
	if out.ID == "" || out.Text == "" {
		return errors.New("finding id and text must not be empty")
	}
	*f = out
	return nil
}

// Evidence is a browser-openable source supporting a Finding.
type Evidence struct {
	ID      string  `json:"id"`
	Source  string  `json:"source"`
	Locator *string `json:"locator"`
	Claim   string  `json:"claim"`
}

// UnmarshalJSON enforces required Evidence fields.
func (e *Evidence) UnmarshalJSON(data []byte) error {
	type rawEvidence struct {
		ID      *string `json:"id"`
		Source  *string `json:"source"`
		Locator *string `json:"locator"`
		Claim   *string `json:"claim"`
	}
	var raw rawEvidence
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if raw.ID == nil || raw.Source == nil || raw.Claim == nil {
		return errors.New("evidence requires id, source and claim")
	}
	out := Evidence{
		ID:      *raw.ID,
		Source:  *raw.Source,
		Locator: raw.Locator,
		Claim:   *raw.Claim,
	}
	if out.ID == "" || out.Source == "" || out.Claim == "" {
		return errors.New("evidence id, source and claim must not be empty")
	}
	*e = out
	return nil
}

// TaskResult is the structured payload returned by B/C/D workers via RESULT.
type TaskResult struct {
	TaskID    string       `json:"task_id"`
	SubtaskID string       `json:"subtask_id"`
	AgentID   string       `json:"agent_id"`
	Status    ResultStatus `json:"status"`
	Findings  []Finding    `json:"findings"`
	Sources   []Evidence   `json:"sources"`
	FetchMs   int          `json:"fetch_ms"`
	ModelMs   int          `json:"model_ms"`
	Error     *TaskError   `json:"error"`
}

// MarshalJSON ensures Findings and Sources always encode as [] instead of null.
func (r TaskResult) MarshalJSON() ([]byte, error) {
	type alias TaskResult
	out := alias(r)
	if out.Findings == nil {
		out.Findings = []Finding{}
	}
	if out.Sources == nil {
		out.Sources = []Evidence{}
	}
	return json.Marshal(out)
}

// UnmarshalJSON parses and validates TaskResult including finding/source cross-references.
func (r *TaskResult) UnmarshalJSON(data []byte) error {
	type rawResult struct {
		TaskID    *string       `json:"task_id"`
		SubtaskID *string       `json:"subtask_id"`
		AgentID   *string       `json:"agent_id"`
		Status    *ResultStatus `json:"status"`
		Findings  *[]Finding    `json:"findings"`
		Sources   *[]Evidence   `json:"sources"`
		FetchMs   *int          `json:"fetch_ms"`
		ModelMs   *int          `json:"model_ms"`
		Error     *TaskError    `json:"error"`
	}
	var raw rawResult
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if raw.TaskID == nil || raw.SubtaskID == nil || raw.AgentID == nil || raw.Status == nil {
		return errors.New("task result requires task_id, subtask_id, agent_id and status")
	}
	out := TaskResult{
		TaskID:    *raw.TaskID,
		SubtaskID: *raw.SubtaskID,
		AgentID:   *raw.AgentID,
		Status:    *raw.Status,
		Findings:  []Finding{},
		Sources:   []Evidence{},
		Error:     raw.Error,
	}
	if raw.Findings != nil && *raw.Findings != nil {
		out.Findings = *raw.Findings
	}
	if raw.Sources != nil && *raw.Sources != nil {
		out.Sources = *raw.Sources
	}
	if raw.FetchMs != nil {
		out.FetchMs = *raw.FetchMs
	}
	if raw.ModelMs != nil {
		out.ModelMs = *raw.ModelMs
	}
	if err := out.Validate(); err != nil {
		return err
	}
	*r = out
	return nil
}

// Validate validates TaskResult fields and cross-references between findings and sources.
func (r TaskResult) Validate() error {
	if r.TaskID == "" {
		return errors.New("task_id must not be empty")
	}
	if r.SubtaskID == "" {
		return errors.New("subtask_id must not be empty")
	}
	if r.AgentID == "" {
		return errors.New("agent_id must not be empty")
	}
	if !r.Status.IsValid() {
		return fmt.Errorf("invalid status %q", r.Status)
	}
	if r.FetchMs < 0 {
		return errors.New("fetch_ms must be >= 0")
	}
	if r.ModelMs < 0 {
		return errors.New("model_ms must be >= 0")
	}
	if r.Error != nil {
		if err := r.Error.Validate(); err != nil {
			return err
		}
	}

	findingIDs := make(map[string]struct{}, len(r.Findings))
	for i, f := range r.Findings {
		if f.ID == "" || f.Text == "" {
			return fmt.Errorf("findings[%d] id and text must not be empty", i)
		}
		if _, dup := findingIDs[f.ID]; dup {
			return errors.New("finding ids must be unique")
		}
		findingIDs[f.ID] = struct{}{}
	}

	knownSources := make(map[string]struct{}, len(r.Sources))
	for i, s := range r.Sources {
		if s.ID == "" || s.Source == "" || s.Claim == "" {
			return fmt.Errorf("sources[%d] id, source and claim must not be empty", i)
		}
		if _, dup := knownSources[s.ID]; dup {
			return errors.New("source ids must be unique")
		}
		knownSources[s.ID] = struct{}{}
	}

	var unknown []string
	seenUnknown := make(map[string]struct{})
	for _, f := range r.Findings {
		for _, sid := range f.SourceIDs {
			if _, ok := knownSources[sid]; !ok {
				if _, already := seenUnknown[sid]; !already {
					seenUnknown[sid] = struct{}{}
					unknown = append(unknown, sid)
				}
			}
		}
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		return fmt.Errorf("findings reference unknown sources: %v", unknown)
	}
	return nil
}
