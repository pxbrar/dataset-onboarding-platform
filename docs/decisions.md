# Decisions

Each entry: what was decided, why, and what would make me change it.

**Bronze holds every record as a map of field name to text.**
A publisher can add, drop or reorder fields and the load still works, because nothing is typed or matched by position on the way in. What the contract makes of the fields is decided afterwards. The cost is that bronze is not directly queryable by column. Changes if a dataset is so large that parsing text on every rebuild is too slow: then bronze would be typed per contract version.

**CSV files are grouped by their header before they are read.**
Spark reads several CSV files in one go by position, using the first file's header. If a publisher inserts a column in the middle, as the yield curve did, the later columns shift silently. The loader reads each file's header itself and reads together only files whose headers match. A test checks that an inserted column leaves the others in place.

**A ledger of files, not a stream checkpoint, drives the batch path.**
The ledger is a table anyone can query: which files were loaded, when, and with which fields. It also lets a file that is re-sent with different contents be loaded again, which a checkpoint keyed on the file name would skip. Streams use a checkpoint, because that is what Structured Streaming provides.

**Typed rows are saved as a silver table before anything filters them.**
The first full test run failed with Spark out of memory while planning a query on a 45-row dataset: the one that filtered on the verdict in the same query that computed thirty typed columns from the same map. The likely cause is the planner's constraint inference over many expressions built from one column. I did not confirm that, but saving the typed rows first removed the failure, and it keeps every later query small. It also means the rules are evaluated once per run, and the silver table is there to inspect.

**Repeats in a stream are resolved at publish time, not inside the stream.**
The first version dropped repeated events inside the stream with a watermark. A test with an event that arrived two hours late showed the same mechanism dropped the late event too, since anything older than the watermark is discarded. For filings that is data loss. The stream now keeps everything and the upsert decides which version of a key is published.

**Published tables are rebuilt from bronze on every run.**
Bronze is the only thing that grows. A product can be recreated at any time, a rerun gives the same table, and a change to a contract's rules applies to all history. At this size it takes seconds. Changes when history is large: upsert and append would be merged incrementally by key, and history would be extended from the newest snapshot instead of recomputed.

**History is computed with window functions over all snapshots.**
Each key's snapshots are compared with the one before. A version starts when the record first appears, changes, or returns after a gap, and ends at the next snapshot where it has changed or gone. One pass, no loop, and deletions and returns fall out of the same rule.

**Too many bad rows hold the table; they do not publish a partial one.**
When more rows are quarantined than the contract allows (1% unless it says otherwise), the published table is left exactly as it was and the catalog shows the dataset as held, with the reason. A consumer keeps yesterday's complete table instead of getting today's damaged one. The last task of the job fails so that someone looks.

**A breaking change needs a new version number, and CI enforces it.**
The comparison is made on every pull request against the branch it would merge into. What counts as breaking is decided from the consumer's side: could someone reading the table get an error or a wrong answer without changing their own code?

**The drafting script leaves descriptions empty on purpose.**
Types and ranges can be guessed from a sample. What a column means cannot. An empty description fails the contract check, so the guess cannot be merged unreviewed.

**The sample is invented.**
It can be committed, and every awkward case in it is known and tested for. The real layouts are still to be confirmed against real files.
