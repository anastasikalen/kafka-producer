package main

import (
	"fmt"
	"time"

	k "github.com/anastasikalen/kafka-producer/internal/kafka"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
)

const topic = "my-topic"

var address = []string{"localhost:9092", "localhost:9093", "localhost:9094"}

func main() {
	p, err := k.NewProducer(address)
	if err != nil {
		logrus.Fatal(err)
	}
	keys := generateUUIDString()
	for i := 0; i < 100; i++ {
		msg := fmt.Sprintf("kafka message - %d", i)
		key := keys[i%len(keys)]
		//key := fmt.Sprintf("key-%d", i%3)
		if err = p.Produce(msg, topic, key, time.Now()); err != nil {
			logrus.Error(err)
		}
	}
}

func generateUUIDString() [20]string {
	var uuids [20]string
	for i := 0; i < 20; i++ {
		uuids[i] = uuid.NewString()
	}
	return uuids
}
