package main

import (
	"log"
	"os"
	"time"

	"context"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func main() {
	natsURL := os.Getenv("NATS_URL")
	if natsURL == "" {
		natsURL = "nats://localhost:4222"
	}
	nc, err := nats.Connect(natsURL)
	if err != nil {
		log.Fatalf("Error connecting to NATS: %v", err)
	}
	defer nc.Close()

	js, err := jetstream.New(nc)
	if err != nil {
		log.Fatalf("Error creating JetStream context: %v", err)
	}

	streamName := "conversation-stream"
	consumerDurableName := "conversation_consumer_localhost_customer_support_sessions_logs"
	subject := "localhost.customer_support.sessions.logs"

	consumerConfig := jetstream.ConsumerConfig{
		Durable:       consumerDurableName,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		AckPolicy:     jetstream.AckExplicitPolicy,
		FilterSubject: subject,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, err = js.CreateOrUpdateConsumer(ctx, streamName, consumerConfig)
	if err != nil {
		log.Fatalf("Error creating/updating consumer: %v", err)
	}

	log.Printf("Successfully created or updated durable consumer: %s on stream: %s", consumerDurableName, streamName)

	// Get the consumer context to fetch messages.
	consumer, err := js.Consumer(ctx, streamName, consumerDurableName)
	if err != nil {
		log.Fatalf("Error getting consumer: %v", err)
	}

	log.Printf("Starting to fetch messages from %v ", subject)

	for {
		msgs, err := consumer.Fetch(1, jetstream.FetchMaxWait(10*time.Second))
		if err != nil {
			if err == nats.ErrTimeout {
				log.Println("No messages available, waiting...")
				continue
			}
			log.Printf("Error fetching messages: %v", err)
			continue
		}

		for msg := range msgs.Messages() {
			meta, err := msg.Metadata()
			if err != nil {
				log.Printf("Error getting message metadata: %v", err)
				continue
			}
			log.Printf("Subject: %s seq: %d", msg.Subject(), meta.Sequence.Stream)
			err = msg.Ack()
			if err != nil {
				log.Printf("Error acknowledging message: %v", err)
			}
		}
	}
}
