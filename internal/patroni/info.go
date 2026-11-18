package patroni

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
)

// Info is the identity part of GET /patroni: what `synha auto check`
// compares between the data nodes.
type Info struct {
	Name           string
	PatroniVersion string
	// ServerVersion is Postgres's version number (for example 170005), 0
	// when Postgres does not run.
	ServerVersion int64
	// SystemID is the database system identifier, "" when unknown.
	SystemID string
}

// PostgresVersion renders ServerVersion as Postgres does, for example "17.5".
func (i Info) PostgresVersion() string {
	if i.ServerVersion <= 0 {
		return ""
	}
	return fmt.Sprintf("%d.%d", i.ServerVersion/10000, i.ServerVersion%10000)
}

// Info reads GET /patroni. The endpoint needs no authentication, so this
// works for the other data node's Patroni too.
func (c *Client) Info(ctx context.Context) (Info, error) {
	const path = "/patroni"
	status, body, err := c.do(ctx, http.MethodGet, path, nil)
	if err != nil {
		return Info{}, err
	}
	if status != http.StatusOK && status != http.StatusServiceUnavailable {
		return Info{}, apiError(http.MethodGet, path, status, body)
	}
	var raw struct {
		ServerVersion int64  `json:"server_version"`
		SystemID      string `json:"database_system_identifier"`
		Patroni       struct {
			Version string `json:"version"`
			Name    string `json:"name"`
		} `json:"patroni"`
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		return Info{}, fmt.Errorf("patroni GET %s: bad JSON: %w", path, err)
	}
	return Info{Name: raw.Patroni.Name, PatroniVersion: raw.Patroni.Version, ServerVersion: raw.ServerVersion, SystemID: raw.SystemID}, nil
}
