# S3 compatibility

Measured, not asserted. The numbers here come from `ceph/s3-tests` — the suite Ceph RGW, MinIO and Garage are all validated against — run against a single-node predastore and recorded in `scripts/s3-tests-baseline.txt`. The suite is pinned by `S3TESTS_REF` in `scripts/s3-tests.sh`.

Maintainers reproduce it with:

```
./scripts/start.sh -w s3tests
make s3-tests
```

## Where it stands

886 cases from `test_s3.py` and `test_headers.py`:

| | count |
| --- | --- |
| pass | 254 |
| fail | 158 |
| skip | 474 |
| error | 0 |

`skip` is two different things, and it matters which:

- **The suite's own skips** (6 of the 474) — the `cloud_restore` cases, which ceph/s3-tests excludes on any implementation before predastore is ever reached.
- **Predastore's deliberate skips** (468 of the 474, selected by `scripts/s3-tests-skips.txt`) — object lock, POST uploads, SSE-C, SSE-KMS, the bucket encryption configuration, bucket logging, ACLs, bucket policy, lifecycle, part of versioning, cross-account bucket access, public access block, and the CORS cases that need one of these or an RGW extension. These are deselected before the run rather than executed and failed. A case only earns a line there when nobody is actively fixing it — see the header of that file for the exact bar, and `pytest_deselected` in `scripts/s3tests/predastore_cleanup.py` for how a deselected case still lands in the manifest as SKIP instead of silently vanishing.

A passing case is never one of the 468, whatever family's marker or node id would otherwise catch it. `pytest_collection_modifyitems` in `predastore_cleanup.py` computes the skip set from the file, then removes anything the committed baseline records as PASS before it deselects the rest, and prints the exception to stderr. The skip list exists to stop re-running known gaps, not to stop measuring what works. 31 SSE cases are held back by this guard, all caught by the `encryption`, `sse_s3` or `bucket_encryption` marker: the `sse-s3` and `unencrypted` cases of `test_copy_enc` and `test_copy_part_enc`, `test_sse_s3_encrypted_upload_*`, and the cases that check a refused or malformed encryption request. All 31 pass and stay measured.

A skip is not a pass. It means predastore has not been measured against that case in this run, on purpose.

The 160 fails are operations predastore attempts and gets wrong, or refuses: conditional request headers, checksums and `GetObjectAttributes`, object tagging, multipart edge cases, bucket ownership controls, and 36 request-validation cases in `test_headers.py`, 21 of which use Signature V2. The gaps that hurt an ordinary client are a much shorter list, and they are in the first table below.

## The gaps that break real clients

| Operation | State | What happens |
| --- | --- | --- |
| Conditional writes and deletes | **Partly served** | `PutObject` evaluates `If-Match` and `If-None-Match: *`. It answers `412 PreconditionFailed` when the condition fails, and `404 NoSuchKey` for `If-Match` on an absent key. `PutObject` answers `501 NotImplemented`, before it reads the body, to `If-None-Match` with a value other than `*`, to an empty `If-Match`, and to both headers on one request. `CompleteMultipartUpload` and the `CopyObject` destination answer `NotImplemented` to `If-Match` or `If-None-Match`, before the body is read and without writing anything. `DeleteObject` does the same for `If-Match`, and `DeleteObjects` refuses the whole batch when any object carries an `ETag`. `mulga-7oevb.6` covers `CompleteMultipartUpload` and `mulga-7oevb.3` conditional deletes. |
| Object tagging | **Refused** | `PutObjectTagging`, `GetObjectTagging` and `DeleteObjectTagging` answer `NotImplemented`, and `x-amz-tagging` on `PutObject` is not applied. Bucket tagging is served. |
| Object ACLs | **Refused** | `GetObjectAcl` and `PutObjectAcl` answer `NotImplemented`. |
| `POST` object | **Missing** | Browser-form uploads. All 36 cases are a deliberate skip below rather than a FAIL. |
| `x-amz-expected-bucket-owner` | **Partly served** | Applied on `DeleteObject`, `DeleteObjects`, `DeleteBucket`, `AbortMultipartUpload`, `ListObjects` (v1 and v2), `ListObjectVersions` and `ListMultipartUploads`: a value that is not the bucket's account id answers `403 AccessDenied`, and an absent header asserts nothing. Every other operation ignores the header rather than refusing it, so a client cannot rely on it outside that list. A config-declared bucket records no owner, so any expected owner is refused for one. |

### How an unserved sub-resource answers

`s3api/routes.go` declares every operation the gate serves, and a route that names no sub-resource does not select a request carrying one. A sub-resource no route serves is refused by name rather than falling through to the plain bucket or object handler, so a client is never answered with the wrong document or has its object overwritten by a tagging or retention request.

What the refusal says depends on the request:

| Request | Predastore |
| --- | --- |
| Read of an unconfigured bucket control that S3 has a "not configured" error for: `lifecycle`, `object-lock`, `ownershipControls`, `policy`, `publicAccessBlock`, `replication`, `website` | 404 with S3's code for it, e.g. `ObjectLockConfigurationNotFoundError` (`internal/gate/routes.go`) |
| Read of a bucket control S3 answers with a populated 200 when unset: `acl`, `encryption`, `notification`, `logging`, `accelerate`, `requestPayment` | `NotImplemented` |
| Any write to an unserved control | `NotImplemented` |
| Any unserved object sub-resource: `acl`, `tagging`, `retention`, `legal-hold`, `attributes`, `torrent`, … | `NotImplemented` |

The not-configured code is the true answer, since nothing is configured and nothing can configure it, and it is the one a client can carry on from: the Terraform AWS provider reads these during refresh and treats the code as absent. A populated 200 is never synthesised, because that would claim a control predastore does not have.

Served sub-resources: bucket `cors`, `tagging`, `versioning`, `versions`, `location`, `uploads` and `delete`, and the multipart `uploads`/`uploadId`/`partNumber` object operations.

### Bucket CORS

`PutBucketCors`, `GetBucketCors` and `DeleteBucketCors` are served, with the validation, limits and error messages of S3. `OPTIONS` on a bucket or object answers the preflight, and a request with an `Origin` that a rule allows gets the `Access-Control-*` headers on every answer, refusals included, as on S3. Three differences from S3:

| Request | S3 | Predastore |
| --- | --- | --- |
| Preflight to a bucket that does not exist | `403 AccessForbidden`, "CORSResponse: Bucket not found" | `403 AccessForbidden`, "CORSResponse: CORS is not enabled for this bucket". The S3 answer needs a bucket read on every unauthenticated preflight only to choose the message. |
| Preflight after `DeleteBucket` left the CORS rules behind (an older gate deleted the bucket, or the cleanup failed) | "Bucket not found", or the rules of the bucket that now has the name | Answered from the rules left behind until they are replaced or deleted. `GetBucketCors` and authorized requests never use them: those check that the rules belong to the current bucket. |
| `PutBucketCors` with `x-amz-checksum-sha512`, `-md5`, `-xxhash64`, `-xxhash3` or `-xxhash128` | Verified and accepted | `400 InvalidRequest` naming the algorithm. `Content-MD5` and the CRC32, CRC32C, CRC64NVME, SHA1 and SHA256 checksums are verified; the SDKs send CRC32 by default. |

A gate applies a change made through another gate within 5 seconds. `GetBucketCors` always reads the stored rules.

## By area

Counts from the committed baseline, `pass`/`fail` only. Each non-skipped case is counted in the first row whose selector matches its name, top to bottom, so the rows sum to the 254/158 above. An area predastore has deliberately not implemented is not here; see the next table.

| Area | Pass | Fail | Selector (test name) | Note |
| --- | --- | --- | --- | --- |
| Server-side encryption | 31 | 0 | `test_copy_enc*`, `test_copy_part_enc*`, `test_sse_*`, `test_encryption_*`, `test_put_obj_enc_*` | Held by the skip guard. Every object is reported as `AES256` (SSE-S3). SSE-C and SSE-KMS requests are refused, so their transfer cases, including `test_encrypted_transfer_*`, which write with a customer key, are deliberate skips. |
| Conditional requests | 20 | 27 | contains `if_match`, `if_none_match`, `ifmatch`, `ifnonematch`, `ifnonmatch`, `ifmodifiedsince`, `ifunmodifiedsince` or `conditional_write` | `GetObject` and `HeadObject` evaluate `If-Match`, `If-None-Match`, `If-Modified-Since` and `If-Unmodified-Since`; `CopyObject` and `UploadPartCopy` evaluate the four `x-amz-copy-source-if-*` conditions and answer `412` when one fails. `PutObject` evaluates `If-Match` and `If-None-Match: *`. The passes are eight `GetObject`, four `CopyObject` and eight `PutObject` cases; `HeadObject`, `UploadPartCopy` and irregular ETag lists are covered by the gate's own tests and by the `s3compat` probe in the mulga repository (`scripts/aws-compliance/s3compat`). The probe sends each condition and both precedence pairs to `GetObject`, `CopyObject` and `UploadPartCopy`, five irregular ETag list forms to `GetObject`, `HeadObject`, `CopyObject` and `UploadPartCopy`, and named source versions to `UploadPartCopy`. Live AWS S3 passes all 95 probe cases, measured on 2026-11-25 in `us-east-1`. Predastore passes 93; the two failures are the suffix range and the repeated delete of an absent key, and the named delete marker passes against its own expectation, `404 NoSuchVersion`. An ETag condition is matched as AWS matches it: split on quotes, commas, spaces and tabs, with any piece equal to the ETag or `*` a match. Of the 27 fails, 18 are conditional `DeleteObject` and `DeleteObjects` cases and 3 are conditional `CompleteMultipartUpload` cases, which fail with the refusal. The other 6 are `PutObject` cases that send `If-None-Match` with an ETag, which predastore answers `501`. The AWS answer to that form is not measured against live AWS here. |
| Checksums and object attributes | 0 | 16 | contains `checksum`, `cksum` or `object_attributes` | |
| Object and bucket tagging | 1 | 11 | ends `_tags`, or contains `tagging` | The pass is bucket tagging. |
| CopyObject / UploadPartCopy | 21 | 4 | `test_object_copy_*`, `test_multipart_copy_*`, `test_upload_part_copy_*` | Invalid ranges and cross-owner copies fail. Both copies answer `403 AccessDenied` when `x-amz-source-expected-bucket-owner` names an account that does not own the source bucket, before any source condition. `UploadPartCopy` copies a named source version; a named delete marker answers `404 NoSuchVersion` where AWS answers `400 InvalidRequest`. A part copy that names no version omits `x-amz-copy-source-version-id`, which AWS returns when the source bucket has versioning enabled. |
| DeleteObjects | 7 | 1 | contains `multi_object` | The fail is the concurrent versioned delete. |
| Multipart upload | 11 | 10 | contains `multipart` | `GetObject` by `partNumber`, empty and single-small uploads, completing an upload twice. |
| ListObjectsV2 | 37 | 5 | `test_bucket_listv2_*`, `test_bucketv2_*`, `test_basic_key_count` | |
| ListObjects (v1) | 38 | 6 | `test_bucket_list_*` | Both versions fail unordered keys and anonymous listing. |
| Versioning | 4 | 0 | `test_versioned_*`, `test_versioning_*` | Only the cases still selected; the rest are in the next table. |
| Bucket create, delete, head | 33 | 31 | `test_bucket_*`, `test_create_bucket_*`, `test_buckets_*`, `test_list_buckets*`, `test_put_bucket_ownership_*`, `test_expected_bucket_owner` | Request validation (12, most of them Signature V2), ownership controls (7), and `ListBuckets` pagination and anonymous access. |
| Object write and read | 33 | 28 | `test_object_{create,write,set_get,metadata,head,read,delete,put,anon,content}*`, `test_100_continue*`, `test_atomic_*` | Request validation and non-ASCII metadata, which S3 itself returns RFC 2047 encoded. `PutObject` of a key that contains NUL, and is otherwise valid, answers `400 BadRequest`, as on S3; a key that also is not valid UTF-8 or has a `.` or `..` segment answers `InvalidKey`. A key with another control character is stored. |
| Raw and presigned HTTP | 11 | 8 | `test_object_raw_*`, `test_object_presigned_*`, `test_object_requestid*` | Anonymous reads and `X-Amz-Expires` bounds. |
| Ranged GET | 5 | 1 | `test_ranged_*` | |
| Bucket CORS | 1 | 0 | contains `cors` | The other CORS cases are deliberate skips; see the next table. |
| Everything else | 1 | 10 | | Object ACLs, object lock, bucket policy, usage, torrent and public access block. |

`test_get_undefined_public_block` is in the last row and still fails, although a `GetPublicAccessBlock` on a bucket with none set answers `NoSuchPublicAccessBlockConfiguration`. Why has not been established.

## Deliberate skips

`scripts/s3-tests-skips.txt` names cases across the areas below, either by pytest marker or by node id where ceph/s3-tests has no marker for the feature. The counts are after the PASS guard described above removes anything actually passing, which is why SSE is 31 lower than its markers alone would catch. The areas are not disjoint — a bucket-policy case that also exercises SSE, or a lifecycle case that also exercises versioning's delete marker, is counted in both rows it belongs to — so the rows sum to 475 while the file skips 468 distinct cases.

| Area | Cases | Selector |
| --- | --- | --- |
| SSE-C, SSE-KMS and the bucket encryption configuration | 116 | `marker:encryption`, `marker:sse_s3`, `marker:bucket_encryption` |
| Bucket logging | 113 | `marker:bucket_logging` |
| Lifecycle | 48 | `marker:lifecycle` (a superset of `lifecycle_expiration`/`lifecycle_transition`) |
| Object lock | 37 | node ids |
| Bucket policy | 36 | `marker:bucket_policy` + 5 `GetBucketPolicyStatus` node ids |
| POST object uploads | 36 | node ids |
| Bucket and object ACLs | 35 | node ids |
| Versioning | 20 | `marker:delete_marker` + 16 node ids |
| CORS cases that need another feature: a public-read ACL, RGW tenants, Signature V2, or RGW answers that differ from S3 | 13 | node ids |
| Cross-account bucket access | 12 | node ids |
| Public access block | 9 | node ids |

Versioning is the exception to the bar above: predastore serves it, and the file still deselects its suspended-bucket, null-version, delete-marker, versioned-ACL and version-id-on-upload cases as not implemented. Those 20 are unmeasured, not known to fail.

Two cases stay selected on purpose despite matching one of these areas by name: `test_object_lock_get_obj_lock_invalid_bucket` and `test_get_undefined_public_block` only check that the gate answers the "not configured" error, which is sub-resource routing rather than the underlying feature. The first passes; the second is the open question above. See the comments above each block in `scripts/s3-tests-skips.txt` for the other cases held back from their name-matching family.

## What is not measured

`test_iam.py`, `test_sts.py`, `test_sns.py`, `test_s3select.py` and `test_s3control.py` are not run. They cover RGW extensions and other AWS services, none of which predastore claims, so including them would fill the manifest with cases that are not a compatibility question.

## Reading the manifest

`scripts/s3-tests-baseline.txt` is one `STATUS|node id` line per case. It is committed so that a change shows up as a diff rather than as an absolute number. `make s3-tests` fails only on a regression — a line that moved off `PASS`, or a case that vanished. `make s3-tests-strict` fails on any failing case and is red by design; it exists to be read.

When a fix lands, re-record in the same change:

```
make s3-tests-baseline
```

## The cleanup replacement

`scripts/s3tests/predastore_cleanup.py` replaces the suite's bucket-teardown helper. It empties a bucket the same way the suite does, with `ListObjectVersions` and `DeleteObjects`, and then also aborts any multipart upload left incomplete. An incomplete upload holds parts under no key, so no listing reports it, the suite's own helper leaves the bucket undeletable, and the `BucketNotEmpty` lands in the setup of the next case as an error that says nothing about the operation it was meant to measure. No test body, assertion or fixture value changes, and cleanup is not a measured behaviour.
