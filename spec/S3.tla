---- MODULE S3 ----
(* This spec models the S3 bucket and object operations as clients see them.  *)
(* Each client sends one request at a time. The server handles each request   *)
(* in one atomic step, or fails it with a server error. The data of an object *)
(* is also its ETag.                                                          *)
(*                                                                            *)
(* The spec does not model 400 Bad Request. Each request set holds only valid *)
(* requests, so a request that S3 refuses as not valid is never sent.         *)

EXTENDS Naturals, TLC

CONSTANTS
  Clients,
  Buckets,
  Keys,
  Data,
  None

ASSUME None \notin UNION {Clients, Buckets, Keys, Data}

VARIABLES
  inflight, \* inflight[c]   : client c's in-flight request, and the server's response (None until
            \*                 the server dispatches a response). None if client c is idle.
  buckets,  \* {b1, ...}     : the set of all live buckets.
  objects   \* objects[b, k] : each live object's stored data, by <<bucket, key>>.

store == <<buckets, objects>>

vars == <<inflight, buckets, objects>>

\* ---- Status codes ----

Ok == 200
NoContent == 204
NotFound == 404
Conflict == 409
PreconditionFailed == 412
InternalServerError == 500
ServiceUnavailable == 503

ServerErrors == {InternalServerError, ServiceUnavailable}

\* ---- State helpers ----

BucketExists(b)    == b \in buckets

ObjectExists(b, k) == <<b, k>> \in DOMAIN objects

BucketContents(b)  == {k \in Keys : ObjectExists(b, k)}

Reply(c, res) == inflight' = [inflight EXCEPT ![c].res = res]

\* ---- CreateBucket (https://docs.aws.amazon.com/AmazonS3/latest/API/API_CreateBucket.html) ----

CreateBucketRequests  == [op : {"CreateBucket"}, bucket : Buckets]
CreateBucketResponses == [status : {Ok, Conflict} \union ServerErrors]

CreateBucket(c, req) ==
  /\ req \in CreateBucketRequests
  /\ \/ \* The bucket already exists.
        /\ BucketExists(req.bucket)
        /\ Reply(c, [status |-> Conflict])
        /\ UNCHANGED buckets
     \/ \* All preconditions are met, so create the bucket empty.
        /\ ~BucketExists(req.bucket)
        /\ buckets' = buckets \union {req.bucket}
        /\ Reply(c, [status |-> Ok])
  /\ UNCHANGED objects

\* ---- HeadBucket (https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadBucket.html) ----

HeadBucketRequests  == [op : {"HeadBucket"}, bucket : Buckets]
HeadBucketResponses == [status : {Ok, NotFound} \union ServerErrors]

HeadBucket(c, req) ==
  /\ req \in HeadBucketRequests
  /\ \/ \* The bucket does not exist.
        /\ ~BucketExists(req.bucket)
        /\ Reply(c, [status |-> NotFound])
     \/ \* All preconditions are met, so report that the bucket exists.
        /\ BucketExists(req.bucket)
        /\ Reply(c, [status |-> Ok])
  /\ UNCHANGED store

\* ---- ListObjectsV2 (https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html) ----

ListObjectsV2Requests  == [op : {"ListObjectsV2"}, bucket : Buckets]
ListObjectsV2Responses == [status : {Ok}, body : SUBSET Keys]
                   \union [status : {NotFound} \union ServerErrors]

ListObjectsV2(c, req) ==
  /\ req \in ListObjectsV2Requests
  /\ \/ \* The bucket does not exist.
        /\ ~BucketExists(req.bucket)
        /\ Reply(c, [status |-> NotFound])
     \/ \* All preconditions are met, so return the bucket's keys.
        /\ BucketExists(req.bucket)
        /\ Reply(c, [status |-> Ok, body |-> BucketContents(req.bucket)])
  /\ UNCHANGED store

\* ---- DeleteBucket (https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteBucket.html) ----

DeleteBucketRequests  == [op : {"DeleteBucket"}, bucket : Buckets]
DeleteBucketResponses == [status : {NoContent, NotFound, Conflict} \union ServerErrors]

DeleteBucket(c, req) ==
  /\ req \in DeleteBucketRequests
  /\ \/ \* The bucket does not exist.
        /\ ~BucketExists(req.bucket)
        /\ Reply(c, [status |-> NotFound])
        /\ UNCHANGED buckets
     \/ \* The bucket is not empty.
        /\ BucketExists(req.bucket)
        /\ BucketContents(req.bucket) /= {}
        /\ Reply(c, [status |-> Conflict])
        /\ UNCHANGED buckets
     \/ \* All preconditions are met, so delete the bucket.
        /\ BucketExists(req.bucket)
        /\ BucketContents(req.bucket) = {}
        /\ buckets' = buckets \ {req.bucket}
        /\ Reply(c, [status |-> NoContent])
  /\ UNCHANGED objects

\* ---- PutObject (https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html) ----

PutObjectRequests  == [op : {"PutObject"}, bucket : Buckets, key : Keys, body : Data]
               \union [op : {"PutObject"}, bucket : Buckets, key : Keys, body : Data, ifMatch : Data]
               \union [op : {"PutObject"}, bucket : Buckets, key : Keys, body : Data, ifNoneMatch : {"*"}]
PutObjectResponses == [status : {Ok, NotFound, Conflict, PreconditionFailed} \union ServerErrors]

PutObject(c, req) ==
  /\ req \in PutObjectRequests
  /\ \/ \* The bucket does not exist.
        /\ ~BucketExists(req.bucket)
        /\ Reply(c, [status |-> NotFound])
        /\ UNCHANGED objects
     \/ \* If-Match names an object that does not exist.
        /\ BucketExists(req.bucket)
        /\ "ifMatch" \in DOMAIN req
        /\ ~ObjectExists(req.bucket, req.key)
        /\ Reply(c, [status |-> NotFound])
        /\ UNCHANGED objects
     \/ \* If-Match names other data, or If-None-Match finds an existing object.
        /\ BucketExists(req.bucket)
        /\ ObjectExists(req.bucket, req.key)
        /\ \/ "ifMatch" \in DOMAIN req /\ objects[req.bucket, req.key] /= req.ifMatch
           \/ "ifNoneMatch" \in DOMAIN req
        /\ Reply(c, [status |-> PreconditionFailed])
        /\ UNCHANGED objects
     \/ \* All preconditions are met, so write the request body to the object path.
        /\ BucketExists(req.bucket)
        /\ "ifMatch" \in DOMAIN req => /\ ObjectExists(req.bucket, req.key)
                                       /\ objects[req.bucket, req.key] = req.ifMatch
        /\ "ifNoneMatch" \in DOMAIN req => ~ObjectExists(req.bucket, req.key)
        /\ objects' = (<<req.bucket, req.key>> :> req.body) @@ objects
        /\ Reply(c, [status |-> Ok])
  /\ UNCHANGED buckets

\* ---- GetObject (https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html) ----

GetObjectRequests  == [op : {"GetObject"}, bucket : Buckets, key : Keys]
GetObjectResponses == [status : {Ok}, body : Data]
               \union [status : {NotFound} \union ServerErrors]

GetObject(c, req) ==
  /\ req \in GetObjectRequests
  /\ \/ \* The object does not exist.
        /\ ~ObjectExists(req.bucket, req.key)
        /\ Reply(c, [status |-> NotFound])
     \/ \* All preconditions are met, so return the object's data.
        /\ ObjectExists(req.bucket, req.key)
        /\ Reply(c, [status |-> Ok, body |-> objects[req.bucket, req.key]])
  /\ UNCHANGED store

\* ---- CopyObject (https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html) ----

CopyObjectRequests  == {req \in [op : {"CopyObject"}, srcBucket  : Buckets, srcKey         : Keys,
                                                      srcIfMatch : Data,    srcIfNoneMatch : {"*"},
                                                      dstBucket  : Buckets, dstKey         : Keys,
                                                      dstIfMatch : Data,    dstIfNoneMatch : {"*"}] :
                            \* The copy source must not be identical to the destination.
                            <<req.srcBucket, req.srcKey>> /= <<req.dstBucket, req.dstKey>>}
CopyObjectResponses == [status : {Ok, NotFound, Conflict, PreconditionFailed} \union ServerErrors]

CopyObject(c, req) ==
  /\ req \in CopyObjectRequests
  /\ \/ \* The source object or the destination bucket does not exist.
        /\ \/ ~ObjectExists(req.srcBucket, req.srcKey)
           \/ ~BucketExists(req.dstBucket)
        /\ Reply(c, [status |-> NotFound])
        /\ UNCHANGED objects
     \/ \* All preconditions are met, so write the source's object data to the destination path.
        /\ ObjectExists(req.srcBucket, req.srcKey)
        /\ BucketExists(req.dstBucket)
        /\ objects' = (<<req.dstBucket, req.dstKey>> :> objects[req.srcBucket, req.srcKey]) @@ objects
        /\ Reply(c, [status |-> Ok])
  /\ UNCHANGED buckets

\* ---- DeleteObject (https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html) ----

DeleteObjectRequests  == [op : {"DeleteObject"}, bucket : Buckets, key : Keys]
DeleteObjectResponses == [status : {NoContent, NotFound} \union ServerErrors]

DeleteObject(c, req) ==
  /\ req \in DeleteObjectRequests
  /\ \/ \* The bucket does not exist.
        /\ ~BucketExists(req.bucket)
        /\ Reply(c, [status |-> NotFound])
        /\ UNCHANGED objects
     \/ \* All preconditions are met, so delete the object key from the bucket. Succeeds even if the object does not exist.
        /\ BucketExists(req.bucket)
        /\ objects' = [<<b, k>> \in DOMAIN objects \ {<<req.bucket, req.key>>} |-> objects[b, k]]
        /\ Reply(c, [status |-> NoContent])
  /\ UNCHANGED buckets

\* ---- Request/Response sets ----

Requests == CreateBucketRequests
     \union HeadBucketRequests
     \union ListObjectsV2Requests
     \union DeleteBucketRequests
     \union PutObjectRequests
     \union GetObjectRequests
     \union CopyObjectRequests
     \union DeleteObjectRequests

\* The responses of each operation, by the op of its request.
Responses == [CreateBucket  |-> CreateBucketResponses,
              HeadBucket    |-> HeadBucketResponses,
              ListObjectsV2 |-> ListObjectsV2Responses,
              DeleteBucket  |-> DeleteBucketResponses,
              PutObject     |-> PutObjectResponses,
              GetObject     |-> GetObjectResponses,
              CopyObject    |-> CopyObjectResponses,
              DeleteObject  |-> DeleteObjectResponses]

\* ---- Client actions ----

Send(c, req) ==
  /\ inflight[c] = None
  /\ inflight' = [inflight EXCEPT ![c] = [req |-> req, res |-> None]]
  /\ UNCHANGED store

Receive(c) ==
  /\ inflight[c] /= None
  /\ inflight[c].res /= None
  /\ inflight' = [inflight EXCEPT ![c] = None]
  /\ UNCHANGED store

\* ---- Server actions ----

Handle(c) ==
  /\ inflight[c] /= None
  /\ inflight[c].res = None
  /\ LET req == inflight[c].req
     IN \/ CreateBucket(c, req)
        \/ HeadBucket(c, req)
        \/ ListObjectsV2(c, req)
        \/ DeleteBucket(c, req)
        \/ PutObject(c, req)
        \/ GetObject(c, req)
        \/ CopyObject(c, req)
        \/ DeleteObject(c, req)

Fail(c, err) ==
  /\ inflight[c] /= None
  /\ inflight[c].res = None
  /\ Reply(c, [status |-> err])
  /\ UNCHANGED store

\* ---- Spec ----

Init ==
  /\ inflight = [c \in Clients |-> None]
  /\ buckets  = {}
  /\ objects  = <<>>

\* One disjunct per action, with every choice bound in its quantifier. Spectacle
\* shows each top-level disjunct as one action and its bound values as arguments.
Next ==
  \/ \E c \in Clients, req \in Requests : Send(c, req)
  \/ \E c \in Clients : Receive(c)
  \/ \E c \in Clients : Handle(c)
  \/ \E c \in Clients, err \in ServerErrors : Fail(c, err)

Fairness == \A c \in Clients : WF_vars(Handle(c))

Spec == Init /\ [][Next]_vars /\ Fairness

TypeOK ==
  /\ DOMAIN inflight = Clients
  /\ \A c \in Clients : inflight[c] /= None =>
       /\ DOMAIN inflight[c] = {"req", "res"}
       /\ inflight[c].req \in Requests
       /\ inflight[c].res \in Responses[inflight[c].req.op] \union {None}
  /\ buckets \subseteq Buckets
  /\ DOMAIN objects \subseteq Buckets \X Keys
  /\ \A <<b, k>> \in DOMAIN objects : objects[b, k] \in Data

====
