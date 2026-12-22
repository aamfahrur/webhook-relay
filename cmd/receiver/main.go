// Command receiver is a demo target that prints every webhook it gets.
package main

import (
	"io"
	"log"
	"net/http"
)

func main() {
	http.HandleFunc("POST /", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		log.Printf("%s %s %q", r.Header.Get("X-Relay-Event-Id"), r.URL, body)
	})
	log.Print("receiver listening on :9000")
	log.Fatal(http.ListenAndServe(":9000", nil))
}
