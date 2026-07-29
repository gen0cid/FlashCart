package outbox

import (
	"testing"
	"time"
)

func TestRetryDelay(t *testing.T) {
	if RetryDelay(time.Second, 0) != time.Second || RetryDelay(time.Second, 3) != 8*time.Second {
		t.Fatal("unexpected retry delay")
	}
}
