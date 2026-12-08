package handlers

import (
	"encoding/xml"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"uuid"

	"github.com/mulgadc/bluebottle/pkg/otelsetup"
	"github.com/mulgadc/bluebottle/pkg/sigv4"
	"github.com/mulgadc/predastore/internal/gate/auth"
	"github.com/mulgadc/predastore/internal/gate/model"
)

// RespondSigV4Error maps a parse/verify sentinel or a credential lookup
// error to the matching S3 error response.
func RespondSigV4Error(w http.ResponseWriter, r *http.Request, claimedKey string, err, lookupErr error) {
	if lookupErr != nil {
		if errors.Is(lookupErr, auth.ErrKeyNotFound) {
			slog.WarnContext(r.Context(), "Unknown access key", "accessKeyID", claimedKey, "remoteAddr", ClientAddr(r))
			WriteS3Error(w, r, http.StatusForbidden, "InvalidAccessKeyId",
				"The AWS Access Key Id you provided does not exist in our records")
			return
		}
		// A permanent fault in the principal's IAM records: deny rather than
		// return a 500 the SDK would retry against a record only an operator
		// can fix. The offending ARN is logged, never returned to the client.
		if errors.Is(lookupErr, auth.ErrPrincipalConfig) {
			slog.ErrorContext(r.Context(), "Principal IAM configuration is invalid — denying",
				"accessKeyID", claimedKey, "error", lookupErr, "remoteAddr", ClientAddr(r))
			WriteS3Error(w, r, http.StatusForbidden, "AccessDenied", "Access Denied")
			return
		}
		slog.ErrorContext(r.Context(), "Credential lookup infrastructure error",
			"accessKeyID", claimedKey, "error", lookupErr, "remoteAddr", ClientAddr(r))
		WriteS3Error(w, r, http.StatusInternalServerError, "InternalError",
			"An internal error occurred while validating credentials")
		return
	}

	switch {
	case errors.Is(err, sigv4.ErrMissingAuthentication):
		WriteS3Error(w, r, http.StatusForbidden, "AccessDenied", "Missing Authorization header")
	case errors.Is(err, sigv4.ErrUnsignedHeader):
		WriteS3Error(w, r, http.StatusBadRequest, "AuthorizationHeaderMalformed", err.Error())
	case errors.Is(err, sigv4.ErrUnsupportedAlgorithm):
		WriteS3Error(w, r, http.StatusBadRequest, "AuthorizationHeaderMalformed", "Invalid Authorization header format")
	case errors.Is(err, sigv4.ErrMalformedAuthorization):
		WriteS3Error(w, r, http.StatusBadRequest, "AuthorizationHeaderMalformed", err.Error())
	case errors.Is(err, sigv4.ErrMalformedPresignedURL):
		WriteS3Error(w, r, http.StatusBadRequest, "AuthorizationQueryParametersError", err.Error())
	case errors.Is(err, sigv4.ErrRequestTimeInvalid):
		WriteS3Error(w, r, http.StatusForbidden, "AccessDenied", "Missing required header: X-Amz-Date")
	case errors.Is(err, sigv4.ErrMissingContentSHA256):
		WriteS3Error(w, r, http.StatusBadRequest, "InvalidRequest", "Missing required header: X-Amz-Content-Sha256")
	case errors.Is(err, sigv4.ErrInvalidContentSHA256):
		WriteS3Error(w, r, http.StatusBadRequest, string(model.ErrInvalidArgument),
			"x-amz-content-sha256 must be UNSIGNED-PAYLOAD, STREAMING-AWS4-HMAC-SHA256-PAYLOAD, STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER, STREAMING-UNSIGNED-PAYLOAD-TRAILER or a valid sha256 value.")
	case errors.Is(err, sigv4.ErrContentSHA256Mismatch):
		slog.WarnContext(r.Context(), "Request body does not match the signed payload hash",
			"accessKeyID", claimedKey,
			"method", r.Method,
			"path", r.URL.Path,
			"payloadHashHeader", r.Header.Get("X-Amz-Content-Sha256"),
			"contentLength", r.Header.Get("Content-Length"),
			"remoteAddr", ClientAddr(r),
		)
		HandleError(w, r, model.ContentSHA256Mismatch(err))
	case errors.Is(err, sigv4.ErrRequestTimeTooSkewed):
		slog.DebugContext(r.Context(), "Request timestamp outside allowed skew", "timestamp", r.Header.Get("X-Amz-Date"))
		WriteS3Error(w, r, http.StatusForbidden, "RequestTimeTooSkewed",
			"The difference between the request time and the current time is too large")
	case errors.Is(err, sigv4.ErrPresignedURLExpired):
		slog.DebugContext(r.Context(), "Presigned URL expired or not yet valid", "timestamp", r.URL.Query().Get("X-Amz-Date"))
		WriteS3Error(w, r, http.StatusForbidden, "AccessDenied", "Request has expired")
	case errors.Is(err, sigv4.ErrSignatureMismatch):
		slog.WarnContext(r.Context(), "SigV4 signature mismatch",
			"accessKeyID", claimedKey,
			"method", r.Method,
			"path", r.URL.Path,
			"host", r.Host,
			"amzDate", r.Header.Get("X-Amz-Date"),
			"payloadHashHeader", r.Header.Get("X-Amz-Content-Sha256"),
			"contentLength", r.Header.Get("Content-Length"),
			"userAgent", r.Header.Get("User-Agent"),
			"proto", r.Proto,
			"remoteAddr", ClientAddr(r),
		)
		WriteS3Error(w, r, http.StatusForbidden, "SignatureDoesNotMatch",
			"The request signature we calculated does not match the signature you provided. Check your key and signing method.")
	default:
		slog.WarnContext(r.Context(), "Unexpected SigV4 verification error", "error", err, "accessKeyID", claimedKey)
		WriteS3Error(w, r, http.StatusForbidden, "AccessDenied", err.Error())
	}
}

// RespondAccountGateError maps an account-status refusal. S3 documents AccountProblem
// for the caller's own account and AllAccessDisabled for the account that owns the
// resource; anything else is a status we could not read, which must not look like a
// verdict on the account.
func RespondAccountGateError(w http.ResponseWriter, r *http.Request, err error, ownerAccount bool) {
	if errors.Is(err, auth.ErrAccountNotActive) {
		if ownerAccount {
			WriteS3Error(w, r, http.StatusForbidden, "AllAccessDisabled", "All access to this Amazon S3 resource has been disabled.")
			return
		}
		WriteS3Error(w, r, http.StatusForbidden, "AccountProblem", "There is a problem with your AWS account that prevents the operation from completing successfully.")
		return
	}
	slog.ErrorContext(r.Context(), "Account status check failed", "error", err, "remoteAddr", ClientAddr(r))
	WriteS3Error(w, r, http.StatusInternalServerError, "InternalError", "An internal error occurred")
}

// WriteS3Error writes an S3 error response.
func WriteS3Error(w http.ResponseWriter, r *http.Request, statusCode int, code, message string) {
	writeS3ErrorBody(w, r, statusCode, S3Error{Code: code, Message: message})
}

// writeS3ErrorBody writes an S3 error response that carries more than a code
// and a message, filling in the request and host IDs.
func writeS3ErrorBody(w http.ResponseWriter, r *http.Request, statusCode int, s3error S3Error) {
	s3error.RequestId = uuid.NewV4().String()
	s3error.HostId = r.Host
	otelsetup.SetRequestErrorCode(r.Context(), s3error.Code)

	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(statusCode)
	if err := xml.NewEncoder(w).Encode(s3error); err != nil {
		slog.DebugContext(r.Context(), "failed to encode XML error response", "error", err)
	}
}

// writeXML writes an XML response.
func writeXML(w http.ResponseWriter, statusCode int, v any) error {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(statusCode)
	return xml.NewEncoder(w).Encode(v)
}

// HandleError converts an operation's error to an S3 error response.
func HandleError(w http.ResponseWriter, r *http.Request, err error) {
	statusCode := http.StatusInternalServerError
	var s3error S3Error

	// The SigV4 payload check rides on the read a handler makes of the request body, so
	// this arrives here rather than from the middleware door. It is the client's error.
	if _, ok := model.IsS3Error(err); !ok && errors.Is(err, sigv4.ErrContentSHA256Mismatch) {
		slog.WarnContext(r.Context(), "Request body does not match the signed payload hash",
			"accessKeyID", auth.AccessKeyID(r.Context()),
			"method", r.Method,
			"path", r.URL.Path,
			"payloadHashHeader", r.Header.Get("X-Amz-Content-Sha256"),
			"remoteAddr", ClientAddr(r),
		)
		err = model.ContentSHA256Mismatch(err)
	}

	if opErr, ok := model.IsS3Error(err); ok {
		statusCode = opErr.StatusCode
		s3error.Code = string(opErr.Code)
		s3error.Message = opErr.Message
		s3error.ClientComputedContentSHA256 = opErr.ClientComputedContentSHA256
		s3error.S3ComputedContentSHA256 = opErr.S3ComputedContentSHA256
	} else {
		switch {
		case strings.Contains(err.Error(), "NoSuchBucket") || strings.Contains(err.Error(), "Bucket not found"):
			statusCode = http.StatusNotFound
			s3error.Code = "NoSuchBucket"
			s3error.Message = "The specified bucket does not exist"
		case strings.Contains(err.Error(), "AccessDenied"):
			statusCode = http.StatusForbidden
			s3error.Code = "AccessDenied"
			s3error.Message = "Access Denied"
		case strings.Contains(err.Error(), "NoSuchKey") || strings.Contains(err.Error(), "not found") || errors.Is(err, os.ErrNotExist):
			statusCode = http.StatusNotFound
			s3error.Code = "NoSuchKey"
			s3error.Message = "The specified key does not exist"
		default:
			s3error.Code = "InternalError"
			s3error.Message = err.Error()
		}
	}

	s3error.RequestId = uuid.NewV4().String()
	s3error.HostId = r.Host
	otelsetup.SetRequestErrorCode(r.Context(), s3error.Code)

	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(statusCode)
	if err := xml.NewEncoder(w).Encode(s3error); err != nil {
		slog.DebugContext(r.Context(), "failed to encode XML error response", "error", err)
	}
}
