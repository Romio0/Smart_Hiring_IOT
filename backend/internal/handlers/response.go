package handlers

import (
	"encoding/json"
	"log"
	"net/http"
)

// uniform structure for error responses
type ErrorResponse struct {
	Status  string `json:"status"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

// WriteJSON sends any value as a JSON
func WriteJSON(w http.ResponseWriter, statusCode int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)

	if err := json.NewEncoder(w).Encode(data); err != nil {
		log.Printf("failed to encode JSON response: %v", err)
	}
}

// sends an error response in JSON format
func WriteError(w http.ResponseWriter, statusCode int, code string, message string) {
	response := ErrorResponse{Status: "error", Code: code, Message: message}
	WriteJSON(w, statusCode, response)
}
