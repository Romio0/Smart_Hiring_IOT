package webhooks

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

type Notifier struct {
	url    string
	client *http.Client
}

func New(url string) *Notifier {
	return &Notifier{
		url:    url,
		client: &http.Client{Timeout: 5 * time.Second},
	}
}

func (n *Notifier) Run(ctx context.Context, rdb *goredis.Client) {
	sub := rdb.PSubscribe(ctx, "job:*:pub")
	defer sub.Close()

	log.Printf("webhooks: sending TOP_CHANGED to %s", n.url)

	for {
		select {
		case <-ctx.Done():
			return
		case msg := <-sub.Channel():
			if err := n.Handle(msg.Channel, msg.Payload); err != nil {
				log.Printf("webhooks: %v", err)
			}
		}
	}
}

func (n *Notifier) Handle(channel, payload string) error {
	var event map[string]any
	if err := json.Unmarshal([]byte(payload), &event); err != nil {
		return err
	}

	if event["type"] != "TOP_CHANGED" {
		return nil
	}

	idText := strings.TrimSuffix(strings.TrimPrefix(channel, "job:"), ":pub")
	jobID, err := strconv.ParseInt(idText, 10, 64)
	if err != nil {
		return fmt.Errorf("bad channel name %q", channel)
	}
	event["job_id"] = jobID

	body, err := json.Marshal(event)
	if err != nil {
		return err
	}

	for try := 1; try <= 3; try++ {
		err = n.send(body)
		if err == nil {
			return nil
		}
		if try < 3 {
			time.Sleep(time.Second)
		}
	}
	return fmt.Errorf("could not send to %s: %w", n.url, err)
}

func (n *Notifier) send(body []byte) error {
	resp, err := n.client.Post(n.url, "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	resp.Body.Close()

	if resp.StatusCode >= 300 {
		return fmt.Errorf("receiver answered %d", resp.StatusCode)
	}
	return nil
}
