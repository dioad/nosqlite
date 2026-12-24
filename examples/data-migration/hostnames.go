package main

import (
	"context"
	"strings"

	"github.com/dioad/nosqlite"
)

// lowercaseHostnames rewrites every endpoint's hostname in lower case.
func lowercaseHostnames(ctx context.Context, endpoints *nosqlite.TableWithTx[Endpoint]) error {
	all, err := endpoints.All(ctx)
	if err != nil {
		return err
	}
	for _, e := range all {
		lower := strings.ToLower(e.Hostname)
		if lower == e.Hostname {
			continue
		}
		clause := nosqlite.Equal("$.hostname", e.Hostname)
		e.Hostname = lower
		if err := endpoints.Update(ctx, clause, e); err != nil {
			return err
		}
	}

	return nil
}
