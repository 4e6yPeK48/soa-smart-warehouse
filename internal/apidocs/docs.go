package apidocs

import (
	"embed"
	"net/http"
)

//go:embed openapi.json swagger/*
var files embed.FS

func Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /openapi.json", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFileFS(w, r, files, "openapi.json")
	})
	mux.Handle("GET /swagger", http.RedirectHandler("/swagger/", http.StatusPermanentRedirect))
	assets := http.FileServerFS(files)
	for _, path := range []string{"/swagger/{$}", "/swagger/swagger-ui.css", "/swagger/swagger-ui-bundle.js"} {
		mux.Handle("GET "+path, assets)
	}
}
