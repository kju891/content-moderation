package kafka

import (
	"context"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type Producer interface {
	Produce(ctx context.Context, key, value []byte) error
	Close()
}

type Consumer interface {
	Poll(ctx context.Context) ([]*kgo.Record, error)
	Close()
}


type FranzProducer struct {
	client *kgo.Client
	topic  string
}

func NewFranzProducer(brokers []string, topic string) (*FranzProducer, error) {
	opts := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.AllowAutoTopicCreation(),
	}

	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}

	return &FranzProducer{
		client: client,
		topic:  topic,
	}, nil
}

func (p *FranzProducer) Produce(ctx context.Context, key, value []byte) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	rec := &kgo.Record{
		Topic: p.topic,
		Key:   key,
		Value: value,
	}

	errCh := make(chan error, 1)

	p.client.Produce(ctx, rec, func(_ *kgo.Record, err error) {
		errCh <- err
	})

	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-errCh:
		return err
	}
}

func (p *FranzProducer) Close() {
	p.client.Close()
}


type FranzConsumer struct {
	client *kgo.Client
}

func NewFranzConsumer(brokers []string, group string, topics ...string) (*FranzConsumer, error) {
	opts := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topics...),
		kgo.SessionTimeout(30 * time.Second),
	}

	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}

	return &FranzConsumer{client: client}, nil
}

func (c *FranzConsumer) Poll(ctx context.Context) ([]*kgo.Record, error) {
	fetches := c.client.PollFetches(ctx)
	if errs := fetches.Errors(); len(errs) > 0 {
		return nil, errs[0].Err
	}

	var records []*kgo.Record
	fetches.EachRecord(func(rec *kgo.Record) {
		records = append(records, rec)
	})

	return records, nil
}

func (c *FranzConsumer) Close() {
	c.client.Close()
}
