package gate

import (
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/mulgadc/bluebottle/pkg/iampolicy"
	"github.com/mulgadc/predastore/internal/gate/auth"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/s3api"
)

// bucketAccessAllowed enforces the S3 default-deny ownership invariant on top
// of an already-allowed IAM policy decision. Same-account callers pass; the
// public flag opens read-only anonymous access (see publicRead);
// SkipPolicyCheck callers (config-defined service accounts) bypass entirely.
// Cross-account writes require a resource-based grant (bucket policy / ACL)
// which is not yet wired up here.
func bucketAccessAllowed(method, action, callerAccountID string, meta *model.BucketMetadata, skipPolicyCheck bool) bool {
	if skipPolicyCheck {
		return true
	}
	if meta == nil {
		return false
	}
	if meta.AccountID != "" && callerAccountID == meta.AccountID {
		return true
	}
	if meta.Public && publicRead(method, action) {
		return true
	}
	// TODO: bucket-policy / ACL evaluation for cross-account grants.
	return false
}

// publicRead reports whether the public flag opens a request: reads only, and
// not the CORS rules, which AWS shows only to a caller granted s3:GetBucketCORS.
func publicRead(method, action string) bool {
	return (method == http.MethodGet || method == http.MethodHead) && action != "s3:GetBucketCORS"
}

// isBulkDelete reports whether a request is POST /{bucket}?delete, the batch
// delete. It addresses no key, so without this it would take the multipart
// mapping below and a principal holding only s3:PutObject could empty a bucket.
func isBulkDelete(r *http.Request, key string) bool {
	return r.Method == http.MethodPost && key == "" && r.URL.Query().Has("delete")
}

// objectPutRoutes are the object-scope PUT routes in dispatch order.
var objectPutRoutes = func() []s3api.Route {
	var out []s3api.Route
	for _, route := range s3api.Routes() {
		if route.Scope == s3api.ScopeObject && route.Method == http.MethodPut {
			out = append(out, route)
		}
	}
	return out
}()

// needsIfMatchRead reports whether a request is a PutObject, as the router
// selects it, that carries If-Match. Copies and part uploads are not.
func needsIfMatchRead(r *http.Request) bool {
	if r.Method != http.MethodPut {
		return false
	}
	if _, ok := r.Header["If-Match"]; !ok {
		return false
	}
	query := r.URL.Query()
	for _, route := range objectPutRoutes {
		if route.Selects(r, query) {
			return route.ID == "PutObject"
		}
	}
	return false
}

// bucketSubResourceActions maps each served bucket sub-resource to the IAM
// action it authorizes against, keyed by method, in the order s3api dispatches
// them, so a request naming two authorizes as the operation it is routed to. It
// covers only the sub-resources predastore serves: an unsupported one is refused
// by its handler, and giving it an action here would imply it does something.
var bucketSubResourceActions = map[string][]struct{ query, action string }{
	http.MethodGet: {
		{"location", "s3:GetBucketLocation"},
		{"tagging", "s3:GetBucketTagging"},
		{"versioning", "s3:GetBucketVersioning"},
		{"cors", "s3:GetBucketCORS"},
		{"versions", "s3:ListBucketVersions"},
		{"uploads", "s3:ListBucketMultipartUploads"},
	},
	http.MethodPut: {
		{"tagging", "s3:PutBucketTagging"},
		{"versioning", "s3:PutBucketVersioning"},
		{"cors", "s3:PutBucketCORS"},
	},
	http.MethodDelete: {
		{"tagging", "s3:PutBucketTagging"},
		{"cors", "s3:PutBucketCORS"},
	},
}

// bucketSubResourceAction returns the action a bucket sub-resource request
// authorizes against, or empty when the request names none that is served.
func bucketSubResourceAction(r *http.Request) string {
	query := r.URL.Query()
	for _, sub := range bucketSubResourceActions[r.Method] {
		if query.Has(sub.query) {
			return sub.action
		}
	}
	return ""
}

// s3Action maps a request and the resolved bucket/key to the IAM S3 action.
// The request is read rather than the method alone because S3 distinguishes
// some operations by sub-resource rather than by method.
func s3Action(r *http.Request, bucket, key string) string {
	hasKey := key != ""

	// A bucket sub-resource is its own operation and carries its own action.
	// Without this a tag write would authorize as s3:CreateBucket, so a policy
	// written for the AWS action set would not mean here what it means on AWS.
	if !hasKey && bucket != "" {
		if action := bucketSubResourceAction(r); action != "" {
			return action
		}
	}

	// Listing an upload's parts and aborting it are actions of their own on AWS,
	// so a deny on either is not escaped through the object action.
	if hasKey && r.URL.Query().Has("uploadId") {
		switch r.Method {
		case http.MethodGet:
			return "s3:ListMultipartUploadParts"
		case http.MethodDelete:
			return "s3:AbortMultipartUpload"
		}
	}

	// Naming a version is a separate action on AWS, and the separation is the
	// point of it: a principal may be allowed to read or delete the current
	// object without being allowed to reach the history behind it.
	namesVersion := hasKey && r.URL.Query().Get("versionId") != ""

	switch r.Method {
	case http.MethodGet:
		if bucket == "" {
			return "s3:ListAllMyBuckets"
		}
		if namesVersion {
			return "s3:GetObjectVersion"
		}
		if hasKey {
			return "s3:GetObject"
		}
		return "s3:ListBucket"
	case http.MethodHead:
		if namesVersion {
			return "s3:GetObjectVersion"
		}
		if hasKey {
			return "s3:GetObject"
		}
		return "s3:ListBucket"
	case http.MethodPut:
		if hasKey {
			return "s3:PutObject"
		}
		return "s3:CreateBucket"
	case http.MethodPost:
		if isBulkDelete(r, key) {
			return "s3:DeleteObject"
		}
		return "s3:PutObject" // multipart uploads
	case http.MethodDelete:
		if namesVersion {
			return "s3:DeleteObjectVersion"
		}
		if hasKey {
			return "s3:DeleteObject"
		}
		return "s3:DeleteBucket"
	default:
		return ""
	}
}

// s3Resource builds the ARN for the resolved bucket/key.
func s3Resource(bucket, key string) string {
	if bucket == "" {
		// ListAllMyBuckets — use ARN wildcard so policies with
		// Resource: "arn:aws:s3:::*" match correctly.
		return "arn:aws:s3:::*"
	}
	if key == "" {
		return "arn:aws:s3:::" + bucket
	}
	return "arn:aws:s3:::" + bucket + "/" + key
}

// maxKeysCondition is s3:max-keys for a listing's max-keys parameter: the
// client's value, unclamped, as AWS supplies it. A value S3 refuses as a page
// size leaves the key absent; the handler answers it with InvalidArgument.
func maxKeysCondition(raw string) (string, bool) {
	n, err := strconv.ParseInt(raw, 10, 32)
	if err != nil || n < 0 {
		return "", false
	}
	return strconv.FormatInt(n, 10), true
}

// conditionKeys resolves the IAM condition context keys for one S3 request.
// s3:prefix is set only for a bucket listing, and s3:max-keys only for a listing
// that names a page size, matching AWS: elsewhere each key is absent, which
// evaluates a condition on it false.
//
// Every key is omitted rather than set empty when unknown: an empty value reads
// as a real value that matches nothing, and on a Deny that silently widens
// access instead of narrowing it.
func conditionKeys(r *http.Request, action string, cred *auth.CredentialResult) iampolicy.ConditionKeys {
	keys := iampolicy.ConditionKeys{
		iampolicy.KeySecureTransport: strconv.FormatBool(r.TLS != nil),
	}
	// Through a VPC endpoint AWS supplies the guest's private address and the
	// endpoint's identity, and no aws:SourceIp: the node's address must never
	// stand in for the guest's.
	if ep, ok := endpointFrom(r.Context()); ok {
		keys[iampolicy.KeySourceVpce] = ep.VpceID
		keys[iampolicy.KeySourceVpc] = ep.VpcID
		keys[iampolicy.KeyVpcSourceIP] = ep.Source.Addr().String()
		// Only an endpoint policy may name aws:PrincipalArn, so only an endpoint
		// request carries it.
		if cred.PrincipalARN != "" {
			keys[iampolicy.KeyPrincipalArn] = cred.PrincipalARN
		}
	} else {
		// A RemoteAddr with no port is passed through rather than dropped.
		sourceIP := r.RemoteAddr
		if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
			sourceIP = host
		}
		if sourceIP != "" {
			keys[iampolicy.KeySourceIP] = sourceIP
		}
	}
	// aws:username is user-only in AWS. A role session's UserName is the
	// caller-chosen RoleSessionName, so gating authorization on it here would
	// let any principal that may assume the role satisfy the condition at will.
	if cred.IsIAMUser() && cred.UserName != "" {
		keys[iampolicy.KeyUsername] = cred.UserName
	}
	// aws:userid is safe for both principal types: neither an IAM user's unique
	// ID nor the role ID and session name STS minted is caller-chosen.
	if cred.UserID != "" {
		keys[iampolicy.KeyUserID] = cred.UserID
	}
	if cred.AccountID != "" {
		keys[iampolicy.KeyPrincipalAccount] = cred.AccountID
	}
	if action == "s3:ListBucket" {
		keys[iampolicy.KeyS3Prefix] = r.URL.Query().Get("prefix")
	}
	if action == "s3:ListBucket" || action == "s3:ListBucketVersions" {
		if v, ok := maxKeysCondition(r.URL.Query().Get("max-keys")); ok {
			keys[iampolicy.KeyS3MaxKeys] = v
		}
	}
	// Resolved from the credential record, never from anything the caller
	// supplies, so unlike aws:username it is safe for a role session too.
	if v, ok := cred.PrincipalTypeCondition(); ok {
		keys[iampolicy.KeyPrincipalType] = v
	}
	// The server clock, never a request header, as aws:CurrentTime is in AWS.
	keys.SetRequestTime(time.Now())
	return keys
}
