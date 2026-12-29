package llm

import "context"

// ErrorKind categorizes LLM client errors so workers can distinguish configuration,
// invalid structured output (worth corrective retry), and transport/API failures.
type ErrorKind int

const (
	KindGeneral ErrorKind = iota
	KindConfiguration
	KindInvalidResponse
)

// Error represents a classified LLM invocation error.
type Error struct {
	Code      string
	Message   string
	Retryable bool
	Kind      ErrorKind
	Err       error
}

func (e *Error) Error() string {
	return e.Message
}

func (e *Error) Unwrap() error {
	return e.Err
}

// JSONCompleter is the minimal LLM interface required by worker agents.
type JSONCompleter interface {
	CompleteJSON(ctx context.Context, systemPrompt, userPrompt string) (map[string]any, error)
	Close() error
}
