package werrors

import "context"

// ErrCancelled is returned when a context is cancelled before a function
// could finish. It is context.Canceled, so errors.Is works either way.
var ErrCancelled = context.Canceled
