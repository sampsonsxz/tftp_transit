// tftpclient_go/internal/web/embed.go
package web

import "embed"

//go:embed static/*
var staticFiles embed.FS

// StaticFS returns the embedded static filesystem.
func StaticFS() embed.FS {
	return staticFiles
}
