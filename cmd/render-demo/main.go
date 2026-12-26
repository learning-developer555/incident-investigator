// Command render-demo serves synthetic render-queue job status on loopback.
package main

import (
	"encoding/json"
	"log"
	"net/http"
	"time"

	"github.com/learning-developer555/incident-investigator/integrations/renderqueue"
)

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		status := renderqueue.Status{ID: id, Queue: "dispatched", Renderer: "succeeded", Artifact: "missing"}
		switch id {
		case "render-101":
		case "render-102":
			status.Renderer, status.Artifact = "running", "unknown"
		default:
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(status)
	})
	server := &http.Server{Addr: "127.0.0.1:8077", Handler: mux, ReadHeaderTimeout: 3 * time.Second}
	log.Printf("Render demo listening on http://%s", server.Addr)
	log.Fatal(server.ListenAndServe())
}
