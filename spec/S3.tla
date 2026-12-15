---- MODULE S3 ----

EXTENDS Naturals, TLC

CONSTANTS
  Clients,
  Buckets,
  Keys,
  Data,
  None

ASSUME None \notin UNION {Clients, Buckets, Keys, Data}

VARIABLES
  request,    \* request[c]    : the in-flight request client c is waiting on, or None.
  response,   \* response[c]   : the response to client c's current or last request, or None.
  buckets,    \* {b1, ...}     : the set of all live buckets.
  objects     \* objects[b, k] : each live object's stored data, by <<bucket, key>>.

store == <<buckets, objects>>

vars == <<request, response, buckets, objects>>

\* ---- Status codes ----

Ok == 200
NoContent == 204
BadRequest == 400
NotFound == 404
Conflict == 409
InternalServerError == 500
ServiceUnavailable == 503

ServerErrors == {InternalServerError, ServiceUnavailable}

\* ---- State helpers ----

BucketExists(b)    == b \in buckets

ObjectExists(b, k) == <<b, k>> \in DOMAIN objects

BucketContents(b)  == {k \in Keys : ObjectExists(b, k)}

Reply(c, res) ==
  /\ response' = [response EXCEPT ![c] = [op |-> request[c].op] @@ res]
  /\ UNCHANGED request

\* ---- CreateBucket (https://docs.aws.amazon.com/AmazonS3/latest/API/API_CreateBucket.html) ----

CreateBucketRequests  == [op : {"CreateBucket"}, bucket : Buckets]
CreateBucketResponses == [op : {"CreateBucket"}, status : {Ok, Conflict} \union ServerErrors]

CreateBucket(c, req) ==
  /\ req \in CreateBucketRequests
  /\ \/ \* The bucket does not exist, so create it empty.
        /\ ~BucketExists(req.bucket)
        /\ buckets' = buckets \union {req.bucket}
        /\ Reply(c, [status |-> Ok])
     \/ \* The bucket already exists.
        /\ BucketExists(req.bucket)
        /\ Reply(c, [status |-> Conflict])
        /\ UNCHANGED buckets
  /\ UNCHANGED objects

\* ---- HeadBucket (https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadBucket.html) ----

HeadBucketRequests  == [op : {"HeadBucket"}, bucket : Buckets]
HeadBucketResponses == [op : {"HeadBucket"}, status : {Ok, NotFound} \union ServerErrors]

HeadBucket(c, req) ==
  /\ req \in HeadBucketRequests
  /\ \/ \* The bucket exists.
        /\ BucketExists(req.bucket)
        /\ Reply(c, [status |-> Ok])
     \/ \* The bucket does not exist.
        /\ ~BucketExists(req.bucket)
        /\ Reply(c, [status |-> NotFound])
  /\ UNCHANGED store

\* ---- ListObjectsV2 (https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html) ----

ListObjectsV2Requests  == [op : {"ListObjectsV2"}, bucket : Buckets]
ListObjectsV2Responses == [op : {"ListObjectsV2"}, status : {Ok}, body : SUBSET Keys]
                   \union [op : {"ListObjectsV2"}, status : {NotFound} \union ServerErrors]

ListObjectsV2(c, req) ==
  /\ req \in ListObjectsV2Requests
  /\ \/ \* The bucket exists, so return its keys.
        /\ BucketExists(req.bucket)
        /\ Reply(c, [status |-> Ok, body |-> BucketContents(req.bucket)])
     \/ \* The bucket does not exist.
        /\ ~BucketExists(req.bucket)
        /\ Reply(c, [status |-> NotFound])
  /\ UNCHANGED store

\* ---- DeleteBucket (https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteBucket.html) ----

DeleteBucketRequests  == [op : {"DeleteBucket"}, bucket : Buckets]
DeleteBucketResponses == [op : {"DeleteBucket"}, status : {NoContent, NotFound, Conflict} \union ServerErrors]

DeleteBucket(c, req) ==
  /\ req \in DeleteBucketRequests
  /\ \/ \* The bucket exists and is empty, so delete it.
        /\ BucketExists(req.bucket)
        /\ BucketContents(req.bucket) = {}
        /\ buckets' = buckets \ {req.bucket}
        /\ Reply(c, [status |-> NoContent])
     \/ \* The bucket does not exist.
        /\ ~BucketExists(req.bucket)
        /\ Reply(c, [status |-> NotFound])
        /\ UNCHANGED buckets
     \/ \* The bucket is not empty.
        /\ BucketExists(req.bucket)
        /\ BucketContents(req.bucket) /= {}
        /\ Reply(c, [status |-> Conflict])
        /\ UNCHANGED buckets
  /\ UNCHANGED objects

\* ---- PutObject (https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html) ----

PutObjectRequests  == [op : {"PutObject"}, bucket : Buckets, key : Keys, body : Data]
PutObjectResponses == [op : {"PutObject"}, status : {Ok, NotFound} \union ServerErrors]

PutObject(c, req) ==
  /\ req \in PutObjectRequests
  /\ \/ \* The bucket exists, so write the object.
        /\ BucketExists(req.bucket)
        /\ objects' = (<<req.bucket, req.key>> :> req.body) @@ objects
        /\ Reply(c, [status |-> Ok])
     \/ \* The bucket does not exist.
        /\ ~BucketExists(req.bucket)
        /\ Reply(c, [status |-> NotFound])
        /\ UNCHANGED objects
  /\ UNCHANGED buckets

\* ---- GetObject (https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html) ----

GetObjectRequests  == [op : {"GetObject"}, bucket : Buckets, key : Keys]
GetObjectResponses == [op : {"GetObject"}, status : {Ok}, body : Data]
               \union [op : {"GetObject"}, status : {NotFound} \union ServerErrors]

GetObject(c, req) ==
  /\ req \in GetObjectRequests
  /\ \/ \* The object exists, so return its data.
        /\ ObjectExists(req.bucket, req.key)
        /\ Reply(c, [status |-> Ok, body |-> objects[<<req.bucket, req.key>>]])
     \/ \* The object does not exist.
        /\ ~ObjectExists(req.bucket, req.key)
        /\ Reply(c, [status |-> NotFound])
  /\ UNCHANGED store

\* ---- CopyObject (https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html) ----

CopyObjectRequests  == [op : {"CopyObject"}, srcBucket : Buckets, srcKey : Keys,
                                             dstBucket : Buckets, dstKey : Keys]
CopyObjectResponses == [op : {"CopyObject"}, status : {Ok, BadRequest, NotFound} \union ServerErrors]

CopyObject(c, req) ==
  LET SrcAndDstExist     == /\ ObjectExists(req.srcBucket, req.srcKey)
                            /\ BucketExists(req.dstBucket)
      SrcAndDstIdentical == <<req.srcBucket, req.srcKey>> = <<req.dstBucket, req.dstKey>>
  IN /\ req \in CopyObjectRequests
     /\ \/ \* The source and destination exist and are different, so copy the object.
           /\ SrcAndDstExist
           /\ ~SrcAndDstIdentical
           /\ objects' = (<<req.dstBucket, req.dstKey>> :> objects[<<req.srcBucket, req.srcKey>>]) @@ objects
           /\ Reply(c, [status |-> Ok])
        \/ \* The source object or the destination bucket does not exist.
           /\ ~SrcAndDstExist
           /\ Reply(c, [status |-> NotFound])
           /\ UNCHANGED objects
        \/ \* The source and destination are the same object.
           /\ SrcAndDstExist
           /\ SrcAndDstIdentical
           /\ Reply(c, [status |-> BadRequest])
           /\ UNCHANGED objects
     /\ UNCHANGED buckets

\* ---- DeleteObject (https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html) ----

DeleteObjectRequests  == [op : {"DeleteObject"}, bucket : Buckets, key : Keys]
DeleteObjectResponses == [op : {"DeleteObject"}, status : {NoContent, NotFound} \union ServerErrors]

DeleteObject(c, req) ==
  /\ req \in DeleteObjectRequests
  /\ \/ \* The bucket exists, so delete the key. This also succeeds if the key does not exist.
        /\ BucketExists(req.bucket)
        /\ objects' = [x \in DOMAIN objects \ {<<req.bucket, req.key>>} |-> objects[x]]
        /\ Reply(c, [status |-> NoContent])
     \/ \* The bucket does not exist.
        /\ ~BucketExists(req.bucket)
        /\ Reply(c, [status |-> NotFound])
        /\ UNCHANGED objects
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

Responses == CreateBucketResponses
      \union HeadBucketResponses
      \union ListObjectsV2Responses
      \union DeleteBucketResponses
      \union PutObjectResponses
      \union GetObjectResponses
      \union CopyObjectResponses
      \union DeleteObjectResponses

\* ---- Client actions ----

Send(c, req) ==
  /\ request[c] = None
  /\ request' = [request EXCEPT ![c] = req]
  /\ response' = [response EXCEPT ![c] = None]
  /\ UNCHANGED store

Receive(c) ==
  /\ request[c] /= None
  /\ response[c] /= None
  /\ request' = [request EXCEPT ![c] = None]
  /\ UNCHANGED <<response, store>>

\* ---- Server actions ----

Handle(c) ==
  /\ request[c] /= None
  /\ response[c] = None
  /\ LET req == request[c]
     IN \/ CreateBucket(c, req)
        \/ HeadBucket(c, req)
        \/ ListObjectsV2(c, req)
        \/ DeleteBucket(c, req)
        \/ PutObject(c, req)
        \/ GetObject(c, req)
        \/ CopyObject(c, req)
        \/ DeleteObject(c, req)

Fail(c, err) ==
  /\ request[c] /= None
  /\ Reply(c, [status |-> err])
  /\ UNCHANGED store

\* ---- Spec ----

Init ==
  /\ request  = [c \in Clients |-> None]
  /\ response = [c \in Clients |-> None]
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
  /\ request  \in [Clients -> Requests \union {None}]
  /\ response \in [Clients -> Responses \union {None}]
  /\ buckets  \subseteq Buckets
  /\ DOMAIN objects \subseteq Buckets \X Keys
  /\ \A o \in DOMAIN objects : objects[o] \in Data

====
