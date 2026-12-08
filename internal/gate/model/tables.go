package model

// Table names for global state. The meta replicas are a plain key-value
// store, so this taxonomy is the gate's alone: it composes a table into
// every key it stores and strips it back off every key it scans.
const (
	TableObjects = "objects" // Object metadata (hash -> shard locations)
	TableBuckets = "buckets" // Bucket metadata
	// TableBucketTags holds bucket tag sets separately from the bucket record,
	// so a config-declared bucket — which has no record — can still be tagged
	// without being given one, and an owner with it.
	TableBucketTags = "buckettags" // Bucket tags (bucket -> tag set)
	// TableBucketVersioning holds each bucket's versioning state, separately
	// from the bucket record for the same reason the tags are: a config-declared
	// bucket has no record to put it in.
	TableBucketVersioning = "bucketversioning" // Bucket versioning state (bucket -> Enabled|Suspended)
	// TableBucketCORS holds each bucket's CORS rules with the creation time of
	// the bucket they were written for, so a later bucket of the same name
	// never applies them.
	TableBucketCORS = "bucketcors" // Bucket CORS rules (bucket -> creation time and rules)
	// TableObjectVersions indexes the versions of every key. Its rows sort
	// newest-first within a key, so one prefix scan answers both "what is the
	// current version of this key" and ListObjectVersions over a whole bucket.
	TableObjectVersions = "objectversions" // Object versions (bucket/key -> version records)
	TableMultipart      = "multipart"      // Multipart upload metadata (uploadID -> metadata)
	TableParts          = "parts"          // Part metadata (uploadID:partNumber -> part info)
	// TableIntents holds one row per conditional write in flight, keyed by
	// object hash and write epoch, naming every node that can hold its shards.
	TableIntents = "intents" // Write intents (hash+epoch -> intent)
	// TableEpochCeiling holds one row per gate node: the highest millisecond
	// its minter may issue an epoch at. Only that gate writes its row.
	TableEpochCeiling = "epochceiling" // Epoch ceilings (gate node -> ms)
)
