package python

type NestedField struct {
	Name    string `json:"name"`
	Type    string `json:"type"`
	Element string `json:"element,omitempty"`
}

type ExecInput struct {
	Query string `json:"query"`
}

type LoadBinding struct {
	Binding int           `json:"binding"`
	Keys    []NestedField `json:"keys"`
	Files   []string      `json:"files"`
}

type LoadInput struct {
	Query          string        `json:"query"`
	Bindings       []LoadBinding `json:"bindings"`
	OutputLocation string        `json:"output_location"`
}

type MergeBinding struct {
	Binding          int           `json:"binding"`
	Query            string        `json:"query"`
	Columns          []NestedField `json:"columns"`
	Files            []string      `json:"files"`
	IdempotencyToken string        `json:"idempotency_token"`
	// InferredDeletesQuery deletes rows published before a completed
	// backfill's boundary. Empty if the binding has no inferred deletes
	// pending.
	InferredDeletesQuery string `json:"truncate_query,omitempty"`
}

type MergeInput struct {
	Bindings []MergeBinding `json:"bindings"`
}

type StatusOutput struct {
	Success bool     `json:"success"`
	Error   string   `json:"error"`
	Stats   JobStats `json:"stats"`
}

// JobStats is what a load or merge job measured of its own work.
type JobStats struct {
	// QueryMs is how long a load's query ran, once Spark had started.
	QueryMs int64 `json:"query_ms"`
	// AppID is the ID of the Spark application that ran a merge, which its
	// snapshots record as their summary's spark.app.id.
	AppID    string         `json:"app_id"`
	Bindings []BindingStats `json:"bindings"`
}

// BindingStats is what a merge job measured of one binding.
type BindingStats struct {
	Binding int `json:"binding"`
	// StartedMs is when the binding's first query started, in Unix
	// milliseconds.
	StartedMs         int64 `json:"started_ms"`
	MergeMs           int64 `json:"merge_ms"`
	InferredDeletesMs int64 `json:"inferred_deletes_ms"`
	// Retries counts the merges that lost to a concurrent commit.
	Retries int `json:"retries"`
}
