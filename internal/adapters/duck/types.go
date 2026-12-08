package duck

import "github.com/leandrolor/cairn/internal/domain"

// Mask names payload fields to remove from one event code.
type Mask struct {
	Code   string
	Fields []string
}

// Source is the data a query sees.
type Source struct {
	Dir   string   // the organization's archive directory; the only readable path
	Files []string // complete parts inside Dir
	Hot   []*domain.Event
	Mask  []Mask
}

// Result is a bounded query result.
type Result struct {
	Columns   []string `json:"columns"`
	Rows      [][]any  `json:"rows"`
	Truncated bool     `json:"truncated"`
}
