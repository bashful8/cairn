// Package mcpserver exposes the catalog and queries to agents over MCP.
package mcpserver

import (
	"context"
	"encoding/json"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/leandrolor/cairn/internal/archive"
	"github.com/leandrolor/cairn/internal/catalog"
)

type listIn struct{}

type listOut struct {
	Events []summary `json:"events"`
}

type summary struct {
	App         string   `json:"app,omitempty"`
	Code        string   `json:"code"`
	Description string   `json:"description"`
	Status      string   `json:"status"`
	Fields      []string `json:"fields"`
}

type proposeIn struct {
	App         string         `json:"app,omitempty" jsonschema:"application slug; empty shares the event across the organization"`
	Code        string         `json:"code" jsonschema:"<domain>.<entity>.<past_action>, e.g. sales.order.placed"`
	Description string         `json:"description" jsonschema:"when exactly the event happens"`
	Schema      map[string]any `json:"schema" jsonschema:"JSON Schema of the payload"`
	PII         []string       `json:"pii,omitempty" jsonschema:"payload fields that hold personal data"`
}

type proposeOut struct {
	Status  string `json:"status"`
	Version int    `json:"version"`
	// Compatibility compares with the previous version of the same draft.
	Compatibility string   `json:"compatibility"`
	Warnings      []string `json:"warnings,omitempty"`
}

type queryIn struct {
	SQL string `json:"sql" jsonschema:"DuckDB SELECT over the view all_events; payload and context are JSON strings"`
}

type queryOut struct {
	Result string `json:"result"`
}

// New builds the server for one organization. It has developer rights: drafts only, PII masked.
func New(store *catalog.Store, arch *archive.Archive, org catalog.Org) *mcp.Server {
	s := mcp.NewServer(&mcp.Implementation{Name: "cairn", Version: "0"}, &mcp.ServerOptions{
		Instructions: "Call list_events before proposing an event: reuse an existing one when it fits. " +
			"Proposals are drafts that a person must activate.",
	})

	mcp.AddTool(s, &mcp.Tool{Name: "list_events", Description: "List the event catalog. Always call this before propose_event. Status: draft (awaiting a person), " +
		"active (reuse it), deprecated (still accepted, do not adopt), retired (rejected)."},
		func(ctx context.Context, _ *mcp.CallToolRequest, _ listIn) (*mcp.CallToolResult, listOut, error) {
			events, err := store.Events(ctx, org)
			out := listOut{Events: []summary{}}
			for _, e := range events {
				fields := []string{}
				var schema struct {
					Properties map[string]json.RawMessage `json:"properties"`
				}
				if len(e.Versions) > 0 && json.Unmarshal(e.Versions[len(e.Versions)-1].Schema, &schema) == nil {
					for name := range schema.Properties {
						fields = append(fields, name)
					}
				}
				out.Events = append(out.Events, summary{e.App, e.Code, e.Description, e.Status, fields})
			}
			return nil, out, err
		})

	mcp.AddTool(s, &mcp.Tool{Name: "propose_event", Description: "Create a DRAFT event definition for a person to review. Call list_events first and do not propose " +
		"an event whose meaning already exists under another code. Proposing the code of an existing draft replaces its schema."},
		func(ctx context.Context, _ *mcp.CallToolRequest, in proposeIn) (*mcp.CallToolResult, proposeOut, error) {
			schema, err := json.Marshal(in.Schema)
			if err != nil {
				return nil, proposeOut{}, err
			}
			attrs := map[string]catalog.Attribute{}
			for _, f := range in.PII {
				attrs[f] = catalog.Attribute{PII: true}
			}
			existing, err := store.Events(ctx, org)
			if err != nil {
				return nil, proposeOut{}, err
			}
			var warnings []string
			for _, e := range existing {
				switch {
				case e.Code != in.Code:
				case e.App == in.App:
					warnings = append(warnings, "this replaces the schema of an existing draft")
				default:
					scope := "application " + e.App
					if e.App == "" {
						scope = "the whole organization"
					}
					warnings = append(warnings, in.Code+" already exists ("+e.Status+") for "+scope+"; reuse it if it means the same")
				}
			}
			v, err := store.Propose(ctx, "mcp", org, catalog.Draft{
				App: in.App, Code: in.Code, Description: in.Description, Schema: schema, Attributes: attrs, DraftOnly: true,
			})
			return nil, proposeOut{Status: "draft", Version: v.Version, Compatibility: v.Compatibility, Warnings: warnings}, err
		})

	mcp.AddTool(s, &mcp.Tool{Name: "query", Description: "Read-only SQL over stored events."},
		func(ctx context.Context, _ *mcp.CallToolRequest, in queryIn) (*mcp.CallToolResult, queryOut, error) {
			res, err := arch.Query(ctx, org.Slug, in.SQL, true)
			if err != nil {
				return nil, queryOut{}, err
			}
			b, err := json.Marshal(res)
			return nil, queryOut{Result: string(b)}, err
		})
	return s
}

// Run serves on stdio until the client disconnects.
func Run(ctx context.Context, store *catalog.Store, arch *archive.Archive, org catalog.Org) error {
	return New(store, arch, org).Run(ctx, &mcp.StdioTransport{})
}
