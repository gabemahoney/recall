package supervise

// The embedder's device seam (SR-16.3).
//
// Before every embedder launch and relaunch the supervisor asks its
// DeviceResolver for the device, passing embedder.device ("" when the
// config names no override). The chosen device becomes the embedder's
// EmbedderDeviceEnvVar; an empty choice leaves that variable unset. A
// resolver error means no device can be used: the embedder is not
// launched, its state is not_started with the error's text as the reason,
// and the supervisor asks again at the next attempt under the restart
// backoff. There is never a fallback to another device or to the CPU.
//
// The error text is recorded verbatim in the durable state and shown on
// both status surfaces, so a resolver returns fixed text that names no
// secret.

import "context"

// DeviceResolver chooses the embedder's device for one launch. configured
// is embedder.device ("" when unset). It returns the device UUID to run
// on, or "" for none, or an error when the embedder must not be launched.
type DeviceResolver func(ctx context.Context, configured string) (string, error)

// ConfiguredDevice is the default DeviceResolver: it returns the
// configured override unchanged and never fails.
func ConfiguredDevice(_ context.Context, configured string) (string, error) {
	return configured, nil
}
