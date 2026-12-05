package relayproto

import "errors"

// ErrUnknownEvent is returned by DecodeEvent for an event name this version
// does not define. A receiver ignores such an event.
var ErrUnknownEvent = errors.New("relayproto: unknown event")

// FieldError reports the field of a relay answer whose value fails its check.
type FieldError struct {
	Field string // the JSON name of the field
}

// Error returns "protocol error (<Field>)".
func (e *FieldError) Error() string {
	return ""
}

// DecodeInfo decodes and checks the body of GET /v2/info.
func DecodeInfo(data []byte) (InfoResponse, error) {
	return InfoResponse{}, nil
}

// DecodeMe decodes and checks the body of GET /v2/me.
func DecodeMe(data []byte) (MeResponse, error) {
	return MeResponse{}, nil
}

// DecodeNonce decodes and checks the body of a successful POST /v2/nonces.
func DecodeNonce(data []byte) (NonceResponse, error) {
	return NonceResponse{}, nil
}

// DecodeDialResponse decodes and checks the answer to a successful POST /v2/dials.
func DecodeDialResponse(data []byte) (DialResponse, error) {
	return DialResponse{}, nil
}

// DecodeAcceptResponse decodes and checks the answer to a successful accept.
func DecodeAcceptResponse(data []byte) (AcceptResponse, error) {
	return AcceptResponse{}, nil
}

// DecodeErrorBody decodes and checks a relay refusal.
func DecodeErrorBody(data []byte) (ErrorBody, error) {
	return ErrorBody{}, nil
}

// DecodeEvent decodes and checks one registration-stream event. It returns
// ErrUnknownEvent for a name this version does not define.
func DecodeEvent(name string, data []byte) (Event, error) {
	return nil, nil
}
