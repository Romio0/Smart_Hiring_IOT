package main

import (
	"fmt"
	"io"
	"log"
	"net/http"
)

func main() {
	http.HandleFunc("POST /webhook", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		fmt.Println("got webhook:", string(body))
	})

	fmt.Println("listening on http://localhost:9000/webhook")
	log.Fatal(http.ListenAndServe(":9000", nil))
}
