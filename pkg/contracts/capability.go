package contracts

import (
	"encoding/json"
	"errors"
)

// Capability is the payload of CAPABILITY_REPORT.
type Capability struct {
	AgentID        string   `json:"agent_id"`
	Name           string   `json:"name"`
	Description    string   `json:"description"`
	SupportedTasks []string `json:"supported_tasks"`
}

// MarshalJSON ensures SupportedTasks always encodes as [] instead of null.
func (c Capability) MarshalJSON() ([]byte, error) {
	type alias Capability
	out := alias(c)
	if out.SupportedTasks == nil {
		out.SupportedTasks = []string{}
	}
	return json.Marshal(out)
}

// UnmarshalJSON requires all four Capability fields to be present.
func (c *Capability) UnmarshalJSON(data []byte) error {
	type rawCapability struct {
		AgentID        *string   `json:"agent_id"`
		Name           *string   `json:"name"`
		Description    *string   `json:"description"`
		SupportedTasks *[]string `json:"supported_tasks"`
	}
	var raw rawCapability
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if raw.AgentID == nil || raw.Name == nil || raw.Description == nil || raw.SupportedTasks == nil {
		return errors.New("missing required capability fields")
	}
	tasks := *raw.SupportedTasks
	if tasks == nil {
		return errors.New("supported_tasks must be a list")
	}
	*c = Capability{
		AgentID:        *raw.AgentID,
		Name:           *raw.Name,
		Description:    *raw.Description,
		SupportedTasks: tasks,
	}
	return nil
}

// Clone returns a deep copy of Capability.
func (c *Capability) Clone() *Capability {
	if c == nil {
		return nil
	}
	tasks := make([]string, len(c.SupportedTasks))
	copy(tasks, c.SupportedTasks)
	return &Capability{
		AgentID:        c.AgentID,
		Name:           c.Name,
		Description:    c.Description,
		SupportedTasks: tasks,
	}
}
