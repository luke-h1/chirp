package profiles

import (
	"context"
	"net/http"

	"github.com/luke-h1/chirp/pkg/httpx"
	"github.com/luke-h1/chirp/pkg/snowflake"
)

type Client struct {
	http *http.Client
	base string
}

func New(c *http.Client, usersURL string) *Client { return &Client{http: c, base: usersURL} }

func (c *Client) Create(ctx context.Context, id snowflake.ID, handle string) error {
	return httpx.DoJSON(ctx, c.http, http.MethodPost, c.base+"/internal/v1/users", map[string]any{"id": id, "handle": handle}, nil)
}
