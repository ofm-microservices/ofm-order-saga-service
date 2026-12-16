package application

import "errors"

var (
	// ErrNilEventBroker reports a missing broker dependency.
	ErrNilEventBroker = errors.New("event broker is nil")
	// ErrNilSessionRepository reports a missing session repository dependency.
	ErrNilSessionRepository = errors.New("session repository is nil")
	// ErrNilStepRepository reports a missing step repository dependency.
	ErrNilStepRepository = errors.New("step repository is nil")
	// ErrNilGigSnapshotClient reports a missing gig snapshot dependency.
	ErrNilGigSnapshotClient = errors.New("gig snapshot client is nil")
	// ErrNilAuthQueryClient reports a missing auth query dependency.
	ErrNilAuthQueryClient = errors.New("auth query client is nil")
	// ErrNilOrderWriteClient reports a missing order write client dependency.
	ErrNilOrderWriteClient = errors.New("order write client is nil")
	// ErrNilPaymentCheckoutClient reports a missing payment checkout client dependency.
	ErrNilPaymentCheckoutClient = errors.New("payment checkout client is nil")
	// ErrNilLogger reports a missing logger dependency.
	ErrNilLogger = errors.New("logger is nil")
	// ErrPublishCommand reports a command publication failure.
	ErrPublishCommand = errors.New("publish command failed")
	// ErrInvalidOrderSnapshot reports an invalid gig snapshot response.
	ErrInvalidOrderSnapshot = errors.New("invalid order snapshot")
	// ErrStartOrderConflict reports reuse of a saga ID for a different order start command.
	ErrStartOrderConflict = errors.New("order start saga identity conflicts with persisted session")
	// ErrGigProjectionNotReady reports that the gig exists but its read model
	// has not received all fallback projections required to start an order.
	ErrGigProjectionNotReady = errors.New("gig projection is not ready")
	// ErrSelfOrderNotAllowed reports that the buyer matches the gig owner.
	ErrSelfOrderNotAllowed = errors.New("self order not allowed")
	// ErrOrderNotOwned reports that the confirm request is not owned by the buyer.
	ErrOrderNotOwned = errors.New("order not owned")
	// ErrInvalidAttachment reports that an order attachment is missing its identity.
	ErrInvalidAttachment = errors.New("invalid order attachment")
	// ErrOrderNotConfirmable reports that the order cannot proceed to checkout yet.
	ErrOrderNotConfirmable = errors.New("order not confirmable")
	// ErrOrderAlreadyPaymentPending reports that checkout has already been requested.
	ErrOrderAlreadyPaymentPending = errors.New("order already payment pending")
	// ErrOrderAlreadyFunded reports that the order has already been funded.
	ErrOrderAlreadyFunded = errors.New("order already funded")
	// ErrConnectOnboardingIncomplete reports the seller cannot receive payment yet.
	ErrConnectOnboardingIncomplete = errors.New("connect onboarding incomplete")
	// ErrOrderRequirementsIncomplete reports the buyer has not answered all required questions.
	ErrOrderRequirementsIncomplete = errors.New("order requirements not completed")
	// ErrOrderMessageIncomplete reports the buyer has not provided the initial message.
	ErrOrderMessageIncomplete = errors.New("order buyer message not completed")
	// ErrOrderNotDeliverable reports that the order cannot accept seller delivery yet.
	ErrOrderNotDeliverable = errors.New("order not deliverable")
	// ErrOrderNotAcceptable reports that the order cannot be accepted yet.
	ErrOrderNotAcceptable = errors.New("order not acceptable")
	// ErrOrderNotRevisionable reports that the order cannot accept a revision request.
	ErrOrderNotRevisionable = errors.New("order not revisionable")
	// ErrOrderNotDisputable reports that the order cannot be disputed yet.
	ErrOrderNotDisputable = errors.New("order not disputable")
	// ErrInvalidDisputeSplit reports that the settlement percentages are invalid.
	ErrInvalidDisputeSplit = errors.New("invalid dispute split")
	// ErrOrderReleaseFailed reports that the payout release failed.
	ErrOrderReleaseFailed = errors.New("order release failed")
)
