---- MODULE S3 ----

CONSTANTS
  Clients,
  Buckets,
  Keys,
  Data,
  None
ASSUME None \notin UNION {Clients, Buckets, Keys, Data}

VARIABLES
  pending,
  stored,
  result

vars == <<pending, stored, result>>

Requests == [op : {"CreateBucket", "HeadBucket", "ListObjects", "DeleteBucket"}, bucket : Buckets]
     \union [op : {"PutObject"}, bucket : Buckets, key : Keys, body : Data]
     \union [op : {"GetObject", "DeleteObject"}, bucket : Buckets, key : Keys]
     \union [op : {"CopyObject"}, srcBucket : Buckets, srcKey : Keys,
                                  dstBucket : Buckets, dstKey : Keys]

Responses == [op : {"CreateBucket"}, status : {200, 409}]
      \union [op : {"HeadBucket"}, status : {200, 404}]
      \union [op : {"ListObjects"}, status : {200}, body : SUBSET Keys]
      \union [op : {"ListObjects"}, status : {404}]
      \union [op : {"DeleteBucket"}, status : {204, 404, 409}]
      \union [op : {"PutObject"}, status : {200, 404}]
      \union [op : {"GetObject"}, status : {200}, body : Data]
      \union [op : {"GetObject"}, status : {404}]
      \union [op : {"CopyObject"}, status : {200, 400, 404}]
      \union [op : {"DeleteObject"}, status : {204, 404}]

KeysIn(b) == {k \in Keys : stored[b][k] /= None}

Init ==
  /\ pending = [c \in Clients |-> None]
  /\ stored = [b \in Buckets |-> None]
  /\ result = [c \in Clients |-> None]

CreateBucket(c, b) ==
  IF stored[b] /= None
  THEN /\ result'[c].status = 409
       /\ UNCHANGED stored
  ELSE /\ stored' = [stored EXCEPT ![b] = [k \in Keys |-> None]]
       /\ result'[c].status = 200

HeadBucket(c, b) ==
  IF stored[b] = None
  THEN /\ result'[c].status = 404
       /\ UNCHANGED stored
  ELSE /\ result'[c].status = 200
       /\ UNCHANGED stored

ListObjects(c, b) ==
  IF stored[b] = None
  THEN /\ result'[c].status = 404
       /\ UNCHANGED stored
  ELSE /\ result'[c].status = 200
       /\ result'[c].body = KeysIn(b)
       /\ UNCHANGED stored

DeleteBucket(c, b) ==
  CASE stored[b] = None ->
         /\ result'[c].status = 404
         /\ UNCHANGED stored
    [] KeysIn(b) /= {} ->
         /\ result'[c].status = 409
         /\ UNCHANGED stored
    [] OTHER ->
         /\ stored' = [stored EXCEPT ![b] = None]
         /\ result'[c].status = 204

PutObject(c, b, k, d) ==
  IF stored[b] = None
  THEN /\ result'[c].status = 404
       /\ UNCHANGED stored
  ELSE /\ stored' = [stored EXCEPT ![b][k] = d]
       /\ result'[c].status = 200

GetObject(c, b, k) ==
  IF stored[b] = None \/ stored[b][k] = None
  THEN /\ result'[c].status = 404
       /\ UNCHANGED stored
  ELSE /\ result'[c].status = 200
       /\ result'[c].body = stored[b][k]
       /\ UNCHANGED stored

CopyObject(c, sb, sk, db, dk) ==
  CASE stored[sb] = None \/ stored[db] = None \/ stored[sb][sk] = None ->
         /\ result'[c].status = 404
         /\ UNCHANGED stored
    [] <<sb, sk>> = <<db, dk>> ->
         /\ result'[c].status = 400
         /\ UNCHANGED stored
    [] OTHER ->
         /\ stored' = [stored EXCEPT ![db][dk] = stored[sb][sk]]
         /\ result'[c].status = 200

DeleteObject(c, b, k) ==
  IF stored[b] = None
  THEN /\ result'[c].status = 404
       /\ UNCHANGED stored
  ELSE /\ stored' = [stored EXCEPT ![b][k] = None]
       /\ result'[c].status = 204

SendRequest ==
  \E c \in Clients,
     req \in Requests :
    /\ pending[c] = None
    /\ pending' = [pending EXCEPT ![c] = req]
    /\ UNCHANGED <<stored, result>>

HandleRequest ==
  \E c \in Clients :
    /\ pending[c] /= None
    /\ result[c] = None
    /\ LET req == pending[c]
       IN \E res \in Responses :
            /\ res.op = req.op
            /\ result' = [result EXCEPT ![c] = res]
            /\ CASE req.op = "CreateBucket" -> CreateBucket(c, req.bucket)
                 [] req.op = "HeadBucket"   -> HeadBucket(c, req.bucket)
                 [] req.op = "ListObjects"  -> ListObjects(c, req.bucket)
                 [] req.op = "DeleteBucket" -> DeleteBucket(c, req.bucket)
                 [] req.op = "PutObject"    -> PutObject(c, req.bucket, req.key, req.body)
                 [] req.op = "GetObject"    -> GetObject(c, req.bucket, req.key)
                 [] req.op = "CopyObject"   -> CopyObject(c, req.srcBucket, req.srcKey,
                                                             req.dstBucket, req.dstKey)
                 [] req.op = "DeleteObject" -> DeleteObject(c, req.bucket, req.key)
            /\ UNCHANGED pending

ReceiveResponse ==
  \E c \in Clients :
    /\ result[c] /= None
    /\ pending' = [pending EXCEPT ![c] = None]
    /\ result' = [result EXCEPT ![c] = None]
    /\ UNCHANGED stored

Next ==
  \/ SendRequest
  \/ HandleRequest
  \/ ReceiveResponse

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ pending \in [Clients -> Requests \union {None}]
  /\ stored \in [Buckets -> [Keys -> Data \union {None}] \union {None}]
  /\ result \in [Clients -> Responses \union {None}]

====
