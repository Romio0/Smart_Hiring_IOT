package webhooks

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

func Start(ctx context.Context, rdb *goredis.Client, url string) {
	sub := rdb.PSubscribe(ctx, "job:*:pub")
	defer sub.Close()

	client := &http.Client{Timeout: 5 * time.Second}

	for msg := range sub.Channel() {
		var event map[string]any
		if err := json.Unmarshal([]byte(msg.Payload), &event); err != nil {
			continue
		}
		if event["type"] != "TOP_CHANGED" {
			continue
		}

		id := strings.TrimSuffix(strings.TrimPrefix(msg.Channel, "job:"), ":pub")
		event["job_id"], _ = strconv.ParseInt(id, 10, 64)

		body, _ := json.Marshal(event)
		resp, err := client.Post(url, "application/json", bytes.NewReader(body))
		if err != nil {
			log.Printf("webhook failed: %v", err)
			continue
		}
		resp.Body.Close()
	}
}
