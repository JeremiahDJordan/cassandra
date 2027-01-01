# SAI indexes of format JA

SSTables and their SAI files (`SAI+ja+...`), which each later build has to read as long as format JA is supported. They are
written and read by `org.apache.cassandra.index.sai.disk.v10.FormatJAGoldenFilesTest`, which has the schema and the rows of
each directory:

| Directory     | Contents |
|---------------|----------|
| `types`       | no clustering columns; literals, also empty ones and two of over 256 bytes with the same start, numbers, decimals, varints, uuids and points; nulls; a second SSTable with rows that were deleted and written again |
| `clusterings` | two clustering columns, one descending; a static column; analyzed text with and without positions; keys, values and entries of a map; a set; a partition with only a static row; rows that were deleted and written again |
| `segments`    | 1000 rows in several segments, written by a compaction; words in most rows, whose lists of rows are outside of the dictionary; positions; a compressed index |
| `vectors`     | an index of vectors, and one of text |

The test also writes the same rows again and compares the bytes of the index files with these, except for the `Meta.db`
of the index of vectors, which has a random ID for each segment. So it fails when the format changes. If that is intended, this command
replaces the files:

    ant testsome -Dtest.name=org.apache.cassandra.index.sai.disk.v10.FormatJAGoldenFilesTest -Dtest.jvm.args="-Dcassandra.test.sai.replace_golden_files=true"

Once a release has written format JA, a change of the format needs a new version instead, and these files stay as they are.
