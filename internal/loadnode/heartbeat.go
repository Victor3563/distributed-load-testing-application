package loadnode

import (
	"context"
	"log"
	"time"
)

func StartHeartbeatLoop(
	ctx context.Context,
	nodeID string,
	displayName string,
	advertisedAddr string,
	stateMachine *StateMachine,
	notifier HeartbeatNotifier,
	interval time.Duration,
) {
	if notifier == nil || stateMachine == nil {
		return
	}
	if interval <= 0 {
		interval = 5 * time.Second
	}

	sendHeartbeat := func() {
		snapshot := stateMachine.Snapshot()
		payload := HeartbeatPayload{
			DisplayName:    displayName,
			AdvertisedAddr: advertisedAddr,
			Status:         snapshot.State,
			RunID:          snapshot.RunID,
			LastError:      snapshot.LastError,
			Payload: map[string]any{
				"updatedAt": snapshot.UpdatedAt.UTC().Format(time.RFC3339),
			},
			Timestamp: time.Now().UTC(),
		}

		if err := notifier.NotifyHeartbeat(ctx, nodeID, payload); err != nil {
			log.Printf("failed to send heartbeat: %v", err)
		}
	}

	sendHeartbeat()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sendHeartbeat()
		}
	}
}
