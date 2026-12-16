package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/ofm-microservices/ofm-common/pkg/logging"
	"github.com/ofm-microservices/ofm-common/pkg/migration/events"
	"github.com/ofm-microservices/ofm-common/pkg/resilience"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"order-saga-service/config"
	app "order-saga-service/internal/application"
)

type recoveryErrorService struct {
	app.Service
	err error
}

func (s recoveryErrorService) StartOrder(context.Context, app.StartOrderCommand) (*app.StartOrderResult, error) {
	return nil, s.err
}

type recoveryErrorBroker struct{ app.EventBroker }

type recoveryConfigBroker struct {
	app.EventBroker
	cfg config.PullConsumerConfig
}

func (b *recoveryConfigBroker) RunPullConsumer(_ context.Context, cfg config.PullConsumerConfig, _ app.MessageHandler) error {
	b.cfg = cfg
	return errors.New("stop test consumer")
}

func TestRecoverySubscriberTreatsMissingCredentialAsPermanent(t *testing.T) {
	subscriber := newRecoveryErrorSubscriber(t, status.Error(codes.NotFound, "auth credential not found"))
	err := subscriber.handle(context.Background(), "", recoveryCommandPayload(t))
	var permanent resilience.PermanentError
	if !errors.As(err, &permanent) {
		t.Fatalf("expected missing credential to be permanent, got %v", err)
	}
}

func TestRecoverySubscriberKeepsUnavailableDependencyRetryable(t *testing.T) {
	subscriber := newRecoveryErrorSubscriber(t, status.Error(codes.Unavailable, "auth service unavailable"))
	err := subscriber.handle(context.Background(), "", recoveryCommandPayload(t))
	var permanent resilience.PermanentError
	if errors.As(err, &permanent) {
		t.Fatalf("expected unavailable dependency to remain retryable, got %v", err)
	}
}

func TestRecoverySubscriberRoutesPoisonCommandsToItsGroupDeadLetterTopic(t *testing.T) {
	logger, err := logging.New("order-saga-test", "test", "error")
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.KafkaConfig{RecoveryTopic: "migration.recovery.commands.order_saga", RecoveryGroup: "order-saga-service-recovery"}
	broker := &recoveryConfigBroker{}
	subscriber, err := NewRecoverySubscriber(broker, recoveryErrorService{}, cfg, logger)
	if err != nil {
		t.Fatal(err)
	}
	_ = subscriber.Subscribe(context.Background())
	if got, want := broker.cfg.DeadLetterSubject, cfg.RecoveryGroup+".dead-letter"; got != want {
		t.Fatalf("recovery dead-letter topic = %q, want %q", got, want)
	}
}

func TestRecoverySubscriberTreatsInvalidSnapshotAsPermanent(t *testing.T) {
	subscriber := newRecoveryErrorSubscriber(t, app.ErrInvalidOrderSnapshot)
	err := subscriber.handle(context.Background(), "", recoveryCommandPayload(t))
	var permanent resilience.PermanentError
	if !errors.As(err, &permanent) {
		t.Fatalf("expected invalid snapshot to be permanent, got %v", err)
	}
}

func TestRecoveryFailureCanRetryOnlyTransientAttemptsBelowLimit(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		attempts int
		want     bool
	}{
		{name: "transient first attempt", err: status.Error(codes.Unavailable, "dependency unavailable"), attempts: 1, want: true},
		{name: "permanent not found", err: resilience.Permanent(status.Error(codes.NotFound, "credential missing")), attempts: 1, want: false},
		{name: "retry limit reached", err: errors.New("dependency timeout"), attempts: resilience.DefaultRetryPolicy.MaxAttempts, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := recoveryFailureCanRetry(tt.err, tt.attempts); got != tt.want {
				t.Fatalf("recoveryFailureCanRetry() = %t, want %t", got, tt.want)
			}
		})
	}
}

func newRecoveryErrorSubscriber(t *testing.T, startErr error) *recoverySubscriber {
	t.Helper()
	logger, err := logging.New("order-saga-test", "test", "error")
	if err != nil {
		t.Fatal(err)
	}
	subscriber, err := NewRecoverySubscriber(recoveryErrorBroker{}, recoveryErrorService{err: startErr}, config.KafkaConfig{}, logger)
	if err != nil {
		t.Fatal(err)
	}
	return subscriber.(*recoverySubscriber)
}

func recoveryCommandPayload(t *testing.T) []byte {
	t.Helper()
	payload, err := json.Marshal(events.Envelope{
		CommandID:      "command-1",
		EventID:        "event-1",
		AggregateType:  "order_saga",
		AggregateID:    "saga-1",
		IdempotencyKey: "idem-1",
		Payload:        json.RawMessage(`{"order_id":"order-1","saga_id":"saga-1"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	return payload
}
