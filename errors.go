package telemetry

import "errors"

// ErrExport is the error of a request the endpoint did not take, in whole or
// in part, or took with an answer that could not be read, as OnError is told
// it; and of a Shutdown that left records unsent. Its own words are of the
// first and the last: the error of an answer that was not read says that,
// and does not say that the endpoint did not take the batch, which nobody
// knows.
var ErrExport = errors.New("the telemetry endpoint did not take the batch")
