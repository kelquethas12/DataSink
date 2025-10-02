package service

import (
	"VladimirMinion/internal/uncase"
	"VladimirMinion/pkg/models"
	"VladimirMinion/utils"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/rabbitmq/amqp091-go"
	"log"
	"time"
)

type Rabbit struct {
	Conn    *amqp091.Connection
	Ctx     context.Context
	Channel *amqp091.Channel
}

func NewRmq(ctx context.Context, url string) (*Rabbit, error) {
	c, err := amqp091.Dial(url)
	if err != nil {
		return nil, fmt.Errorf("rabbit dial: %w", err)
	}
	channel, err := c.Channel()
	utils.FatalOnError(err, "Failed to open a Channel")
	err = channel.Confirm(false)
	utils.FatalOnError(err, "Failed confirm Channel")
	rb := &Rabbit{Conn: c, Ctx: ctx, Channel: channel}
	createQueue(rb, "logs")
	return rb, nil
}

type ConsumerOptions struct {
	Prefetch      int
	BatchSize     int
	FlushInterval time.Duration
}

func DefaultConsumerOptions() ConsumerOptions {
	return ConsumerOptions{
		Prefetch:      1000,
		BatchSize:     1000,
		FlushInterval: 200 * time.Millisecond,
	}
}

func RunConsumer(ctx context.Context, r *Rabbit, sink *ClickHouse, queue string, opts ConsumerOptions) error {
	ch, err := r.Conn.Channel()
	if err != nil {
		return fmt.Errorf("amqp Channel: %w", err)
	}
	defer func() { _ = ch.Close() }()

	prefetch := opts.Prefetch
	if prefetch <= 0 {
		prefetch = 10
	}
	if err := ch.Qos(prefetch, 0, false); err != nil {
		return fmt.Errorf("amqp qos: %w", err)
	}

	msgs, err := ch.Consume(queue, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("amqp consume: %w", err)
	}
	log.Printf("consumer started: queue=%s prefetch=%d", queue, prefetch)

	preview := func(s string) string {
		const max = 2000
		if len(s) <= max {
			return s
		}
		return s[:max] + "...(truncated)"
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()

		case d, ok := <-msgs:
			if !ok {
				return errors.New("deliveries channel closed")
			}

			raw := string(d.Body)
			log.Printf("RMQ RAW queue=%s size=%d body=%s", queue, len(raw), preview(raw))

			var rm models.RabbitMsg
			if err := json.Unmarshal(d.Body, &rm); err != nil {
				log.Printf("BAD JSON -> DROP: err=%v body=%s", err, preview(raw))
				_ = d.Nack(false, false)
				continue
			}

			fullTable, err := uncase.ComposeFullTable(rm.Database, rm.Table)
			if err != nil {
				log.Printf("BAD IDS -> DROP: err=%v db=%q tbl=%q", err, rm.Database, rm.Table)
				_ = d.Nack(false, false)
				continue
			}

			row := make(map[string]any, len(rm.Objects)+2)
			for _, o := range rm.Objects {
				if o.ColumnName == "" {
					continue
				}

				val := uncase.DetectType(o.Value)

				if mv, ok := val.(map[string]any); ok {
					// Это случай массива объектов → DetectType вернул {"items.name": [...], "items.qty": [...]}
					for k, v2 := range mv {
						row[k] = v2
					}
					// ВАЖНО: здесь НЕ добавляем row[o.ColumnName]!
					continue
				}

				// Обычные поля (username, caseName и т.п.)
				if !uncase.IsSafeIdent(o.ColumnName) {
					log.Printf("SKIP unsafe column: %q", o.ColumnName)
					continue
				}
				row[o.ColumnName] = val
			}

			row["_ingested_at"] = time.Now().UTC().Format("2006-01-02 15:04:05.000")

			rowJSON, _ := json.Marshal(row)
			log.Printf("INSERT TRY table=%s row=%s", fullTable, string(rowJSON))

			if err := sink.InsertRowSQL(fullTable, row); err != nil {
				log.Printf("INSERT FAIL table=%s err=%v redelivered=%v", fullTable, err, d.Redelivered)
				if d.Redelivered {
					_ = d.Nack(false, false)
					log.Printf("DROP msg after redelivery table=%s", fullTable)
				} else {
					_ = d.Nack(false, true)
					log.Printf("REQUEUE msg table=%s", fullTable)
				}
				continue
			}
			log.Printf("INSERT OK table=%s", fullTable)

			// успех
			_ = d.Ack(false)
			log.Printf("INSERT OK table=%s (acked)", fullTable)
		}
	}
}

func createQueue(r *Rabbit, queueName string) {
	args := amqp091.Table{
		"x-message-ttl": int32(172800000),
	}
	queue, err := r.Channel.QueueDeclare(
		queueName,
		true,
		false,
		false,
		false,
		args,
	)
	utils.FatalOnError(err, "Failed to declare a queue")
	fmt.Printf("Queue %q is created with %d messages\n", queue.Name, queue.Messages)
}
